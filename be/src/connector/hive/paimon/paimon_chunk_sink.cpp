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

#include "connector/hive/paimon/paimon_chunk_sink.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/api_vector.h>
#include <arrow/compute/exec.h>
#include <fmt/format.h>
#include <paimon/bucket/bucket_id_calculator.h>
#include <paimon/commit_message.h>
#include <paimon/executor.h>
#include <paimon/file_store_write.h>
#include <paimon/record_batch.h>
#include <paimon/schema/schema.h>
#include <paimon/write_context.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <charconv>
#include <condition_variable>
#include <cstdio>
#include <limits>
#include <map>
#include <mutex>
#include <new>
#include <set>
#include <string_view>
#include <utility>

#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/struct_column.h"
#include "common/logging.h"
#include "common/thread/priority_thread_pool.hpp"
#include "connector/hive/paimon/paimon_file_system.h"
#include "connector/hive/paimon/paimon_sdk_compat.h"
#include "connector/hive/paimon/paimon_write_column_converter.h"
#include "connector/hive/paimon/tracked_paimon_memory_pool.h"
#include "connector_primitive/sink_memory_manager.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "exprs/paimon_functions.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {

// CommitMessage wire format version emitted by the pinned paimon-cpp 0.4.0 SDK.
constexpr int32_t kExpectedPaimonCommitSerializerVersion = 13;
// paimon-cpp 0.4.0's v13 DataFileMeta BinaryRow only appends nullable field #20
// (column_max_sequence_numbers, always null for StarRocks writes). Both Java 2.0.0's v12
// deserializer and C++'s v12 deserializer decode it losslessly, so reporting wire version 12
// preserves both publish and abort during BE/CN-first rolling upgrades against old FEs.
constexpr int32_t kPaimonWireCommitSerializerVersion = 12;

Status native_status(const paimon::Status& status, std::string_view action) {
    if (status.ok()) return Status::OK();
    // SDK messages can contain filesystem paths, option values and credential-bearing URLs.
    // Keep the operation for correlation without propagating the untrusted message to FE/logs.
    const auto message = fmt::format("Paimon native {} failed", action);
    if (status.IsOutOfMemory() || status.IsCapacityError()) return Status::MemoryLimitExceeded(message);
    if (status.IsCancelled()) return Status::Cancelled(message);
    if (status.IsNotImplemented()) return Status::NotSupported(message);
    if (status.IsInvalid() || status.IsTypeError() || status.IsIndexError() || status.IsSerializationError()) {
        return Status::InvalidArgument(message);
    }
    return Status::IOError(message);
}

template <typename T>
StatusOr<T> native_result(paimon::Result<T>&& result, std::string_view action) {
    if (!result.ok()) return native_status(result.status(), action);
    return std::move(result).value();
}

template <typename T>
StatusOr<T> arrow_result(arrow::Result<T>&& result) {
    if (!result.ok()) {
        return result.status().IsOutOfMemory() ? Status::MemoryLimitExceeded("Paimon Arrow allocation failed")
                                               : Status::InvalidArgument("Paimon Arrow conversion failed");
    }
    return std::move(result).ValueOrDie();
}

Status arrow_status(const arrow::Status& status) {
    return status.ok() ? Status::OK() : Status::InvalidArgument("Paimon Arrow export failed");
}

// A per-driver hard allocation budget shared by the supplied native and Arrow pools. Native
// buffer options alone are not a bound (large values/rows can allocate more than one buffer).
class WriteMemoryBudget {
public:
    explicit WriteMemoryBudget(uint64_t limit) : _limit(limit) {}
    bool reserve(uint64_t bytes) {
        auto used = _used.load();
        do {
            if (used > _limit || bytes > _limit - used) return false;
        } while (!_used.compare_exchange_weak(used, used + bytes));
        return true;
    }
    void release(uint64_t bytes) { _used.fetch_sub(bytes); }

private:
    uint64_t _limit;
    std::atomic<uint64_t> _used{0};
};

class WriteNativePool final : public TrackedPaimonMemoryPool {
public:
    WriteNativePool(MemTracker* tracker, std::shared_ptr<WriteMemoryBudget> budget)
            : TrackedPaimonMemoryPool(tracker), _budget(std::move(budget)) {}
    void* Malloc(uint64_t size, uint64_t alignment) override {
        if (!_budget->reserve(size)) throw std::bad_alloc();
        try {
            return TrackedPaimonMemoryPool::Malloc(size, alignment);
        } catch (...) {
            _budget->release(size);
            throw;
        }
    }
    void* Realloc(void* pointer, size_t old_size, size_t new_size, uint64_t alignment) override {
        if (new_size > old_size && !_budget->reserve(new_size - old_size)) throw std::bad_alloc();
        try {
            auto* result = TrackedPaimonMemoryPool::Realloc(pointer, old_size, new_size, alignment);
            if (result == nullptr && new_size != 0) throw std::bad_alloc();
            if (new_size < old_size) _budget->release(old_size - new_size);
            return result;
        } catch (...) {
            if (new_size > old_size) _budget->release(new_size - old_size);
            throw;
        }
    }
    void Free(void* pointer, uint64_t size) override {
        TrackedPaimonMemoryPool::Free(pointer, size);
        _budget->release(size);
    }
    void Free(void* pointer, uint64_t size, uint64_t alignment) override {
        TrackedPaimonMemoryPool::Free(pointer, size, alignment);
        _budget->release(size);
    }

private:
    std::shared_ptr<WriteMemoryBudget> _budget;
};

// Arrow is the SDK's bundled copy here, never the executable's copy. Both pools explicitly fix
// the TLS tracker because native writes also allocate/free from executor threads.
class WriteArrowPool final : public arrow::MemoryPool {
public:
    WriteArrowPool(MemTracker* tracker, std::shared_ptr<WriteMemoryBudget> budget)
            : _tracker(tracker), _budget(std::move(budget)), _delegate(arrow::default_memory_pool()) {}
    arrow::Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_tracker);
        if (size < 0 || !_budget->reserve(size)) return arrow::Status::OutOfMemory("Paimon writer memory bound");
        auto status = _delegate.Allocate(size, alignment, out);
        if (!status.ok()) _budget->release(size);
        return status;
    }
    arrow::Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment, uint8_t** ptr) override {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_tracker);
        if (new_size < 0 || old_size < 0) return arrow::Status::Invalid("Invalid allocation size");
        if (new_size > old_size && !_budget->reserve(new_size - old_size)) {
            return arrow::Status::OutOfMemory("Paimon writer memory bound");
        }
        auto status = _delegate.Reallocate(old_size, new_size, alignment, ptr);
        if (!status.ok() && new_size > old_size) _budget->release(new_size - old_size);
        if (status.ok() && new_size < old_size) _budget->release(old_size - new_size);
        return status;
    }
    void Free(uint8_t* ptr, int64_t size, int64_t alignment) override {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_tracker);
        _delegate.Free(ptr, size, alignment);
        _budget->release(size);
    }
    int64_t bytes_allocated() const override { return _delegate.bytes_allocated(); }
    int64_t max_memory() const override { return _delegate.max_memory(); }
    int64_t total_bytes_allocated() const override { return _delegate.total_bytes_allocated(); }
    int64_t num_allocations() const override { return _delegate.num_allocations(); }
    std::string backend_name() const override { return "paimon-write-tracked"; }

private:
    MemTracker* _tracker;
    std::shared_ptr<WriteMemoryBudget> _budget;
    arrow::ProxyMemoryPool _delegate;
};

StatusOr<TPaimonOverwriteMode::type> resolve_overwrite_mode(const TPaimonTableSink& sink) {
    const auto& names = _TPaimonOverwriteMode_VALUES_TO_NAMES;
    if (sink.__isset.write_mode) {
        auto it = names.find(sink.write_mode);
        if (it == names.end()) {
            return Status::InvalidArgument("Unknown Paimon overwrite mode");
        }
        if (sink.__isset.overwrite_mode && sink.overwrite_mode != it->second) {
            return Status::InvalidArgument("Conflicting Paimon overwrite modes");
        }
        return sink.write_mode;
    }
    for (const auto& [mode, name] : names) {
        if (sink.overwrite_mode == name) {
            return static_cast<TPaimonOverwriteMode::type>(mode);
        }
    }
    return Status::InvalidArgument("Unknown Paimon overwrite mode");
}

StatusOr<TPaimonDmlType::type> resolve_dml_type(const TPaimonTableSink& sink) {
    if (!sink.__isset.dml_type) {
        return TPaimonDmlType::INSERT;
    }
    const auto& names = _TPaimonDmlType_VALUES_TO_NAMES;
    if (names.find(sink.dml_type) == names.end()) {
        return Status::InvalidArgument("Unknown Paimon DML type");
    }
    return sink.dml_type;
}

paimon::RecordBatch::RowKind to_native_row_kind(TPaimonDmlType::type dml_type) {
    switch (dml_type) {
    case TPaimonDmlType::INSERT:
        return paimon::RecordBatch::RowKind::INSERT;
    case TPaimonDmlType::DELETE:
        return paimon::RecordBatch::RowKind::DELETE;
    case TPaimonDmlType::UPDATE:
        return paimon::RecordBatch::RowKind::UPDATE_AFTER;
    }
    return paimon::RecordBatch::RowKind::INSERT;
}

std::string_view dml_type_name(TPaimonDmlType::type dml_type) {
    switch (dml_type) {
    case TPaimonDmlType::INSERT:
        return "INSERT";
    case TPaimonDmlType::DELETE:
        return "DELETE";
    case TPaimonDmlType::UPDATE:
        return "UPDATE";
    }
    return "INSERT";
}

std::string trim_ascii(std::string_view text) {
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
        text.remove_prefix(1);
    }
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) {
        text.remove_suffix(1);
    }
    return std::string(text);
}

bool is_option_enabled(const std::map<std::string, std::string>& options, const std::string& key) {
    auto it = options.find(key);
    if (it == options.end()) {
        return false;
    }
    std::string normalized = trim_ascii(it->second);
    std::transform(normalized.begin(), normalized.end(), normalized.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return normalized == "true";
}

struct ValidatedContract {
    TPaimonOverwriteMode::type write_mode;
    TPaimonDmlType::type dml_type;
};

StatusOr<ValidatedContract> validate_contract(const TPaimonTableSink& sink) {
    if (!sink.__isset.writer_protocol_version ||
        (sink.writer_protocol_version != 1 && sink.writer_protocol_version != 2 && sink.writer_protocol_version != 3)) {
        return Status::NotSupported("Paimon writer protocol must be 1, 2, or 3; upgrade FE and BE together");
    }
    if (!sink.__isset.location || sink.location.empty() || !sink.__isset.table_identity ||
        sink.table_identity.empty() || !sink.__isset.schema_id || sink.schema_id < 0 || !sink.__isset.schema_json ||
        sink.schema_json.empty() || !sink.__isset.column_names || sink.column_names.empty() ||
        !sink.__isset.partition_columns || !sink.__isset.bucket_columns || !sink.__isset.primary_key_columns ||
        !sink.__isset.bucket_count) {
        return Status::InvalidArgument("Paimon sink is missing its frozen table/schema contract");
    }
    if (!sink.__isset.operation_id || sink.operation_id.empty() || !sink.__isset.commit_user ||
        sink.commit_user.empty() || (!sink.__isset.write_mode && !sink.__isset.overwrite_mode)) {
        return Status::InvalidArgument("Paimon sink is missing its operation/commit identity");
    }
    ASSIGN_OR_RETURN(auto write_mode, resolve_overwrite_mode(sink));
    ASSIGN_OR_RETURN(auto dml_type, resolve_dml_type(sink));
    if (dml_type == TPaimonDmlType::DELETE && sink.writer_protocol_version < 2) {
        return Status::NotSupported("Paimon DELETE requires writer protocol >= 2; upgrade FE and BE together");
    }
    if (dml_type == TPaimonDmlType::UPDATE && sink.writer_protocol_version < 3) {
        return Status::NotSupported("Paimon UPDATE requires writer protocol >= 3; upgrade FE and BE together");
    }
    if (sink.writer_protocol_version >= 2 && !sink.__isset.dml_type) {
        return Status::InvalidArgument("Paimon writer protocol >= 2 requires explicit dml_type");
    }
    if (dml_type != TPaimonDmlType::INSERT) {
        const auto op = dml_type_name(dml_type);
        if (sink.primary_key_columns.empty()) {
            return Status::NotSupported(fmt::format("Paimon {} requires a primary-key table", op));
        }
        if (write_mode != TPaimonOverwriteMode::APPEND) {
            return Status::InvalidArgument(fmt::format("Paimon {} requires APPEND write mode", op));
        }
        if (sink.__isset.static_partition && !sink.static_partition.empty()) {
            return Status::InvalidArgument(fmt::format("Paimon {} does not support static partition target", op));
        }
    }
    if (sink.bucket_count == 0 || sink.bucket_count < -1 ||
        (!sink.primary_key_columns.empty() && sink.bucket_count <= 0)) {
        return Status::NotSupported("Paimon writes require fixed PK buckets or fixed/unaware append buckets");
    }
    if (sink.bucket_count > 0 &&
        (!sink.__isset.bucket_routed || !sink.bucket_routed || !sink.__isset.routing_bucket_slot_id)) {
        return Status::NotSupported("Paimon fixed-bucket writes require native pre-exchange bucket ownership routing");
    }
    for (const auto& name : sink.partition_columns) {
        if (!sink.primary_key_columns.empty() &&
            std::find(sink.primary_key_columns.begin(), sink.primary_key_columns.end(), name) ==
                    sink.primary_key_columns.end()) {
            return Status::NotSupported("Paimon cross-partition primary-key writes are not supported");
        }
    }
    return ValidatedContract{write_mode, dml_type};
}

// SDK Arrow erases CHAR/VARCHAR/BINARY length. Reattach those bounds from the already-validated
// complete native schema JSON, recursively, without rebuilding native field ids/nullability.
StatusOr<std::shared_ptr<arrow::Field>> add_length_bounds(const std::shared_ptr<arrow::Field>& field,
                                                          const rapidjson::Value& native_type) {
    auto result = field;
    if (native_type.IsString()) {
        std::string_view type(native_type.GetString(), native_type.GetStringLength());
        auto open = type.find('(');
        if (open != std::string_view::npos && field->type()->id() == arrow::Type::TIMESTAMP &&
            (type.substr(0, open) == "TIMESTAMP" || type.substr(0, open) == "TIMESTAMP_LTZ")) {
            const auto close = type.find(')', open);
            if (close == std::string_view::npos) return Status::InvalidArgument("Malformed Paimon timestamp precision");
            int32_t precision = -1;
            const auto text = type.substr(open + 1, close - open - 1);
            const auto parsed = std::from_chars(text.data(), text.data() + text.size(), precision);
            if (parsed.ec != std::errc() || parsed.ptr != text.data() + text.size() || precision < 0 || precision > 9) {
                return Status::InvalidArgument("Malformed Paimon timestamp precision");
            }
            auto metadata = field->metadata() ? field->metadata()->Copy() : std::make_shared<arrow::KeyValueMetadata>();
            RETURN_IF_ERROR(
                    arrow_status(metadata->Set("starrocks.paimon.timestamp.precision", std::to_string(precision))));
            result = field->WithMetadata(std::move(metadata));
        }
        if (open != std::string_view::npos &&
            (type.substr(0, open) == "CHAR" || type.substr(0, open) == "VARCHAR" || type.substr(0, open) == "BINARY" ||
             type.substr(0, open) == "VARBINARY")) {
            const auto close = type.find(')', open);
            int32_t length = 0;
            if (close == std::string_view::npos) return Status::InvalidArgument("Malformed Paimon length bound");
            auto text = type.substr(open + 1, close - open - 1);
            auto parsed = std::from_chars(text.data(), text.data() + text.size(), length);
            if (parsed.ec != std::errc() || parsed.ptr != text.data() + text.size() || length <= 0) {
                return Status::InvalidArgument("Malformed Paimon length bound");
            }
            auto metadata = field->metadata() ? field->metadata()->Copy() : std::make_shared<arrow::KeyValueMetadata>();
            RETURN_IF_ERROR(arrow_status(metadata->Set("starrocks.paimon.length", std::to_string(length))));
            result = field->WithMetadata(std::move(metadata));
        }
    } else if (native_type.IsObject()) {
        switch (field->type()->id()) {
        case arrow::Type::LIST: {
            if (!native_type.HasMember("element")) return Status::InvalidArgument("Missing Paimon array element");
            auto list = std::static_pointer_cast<arrow::ListType>(field->type());
            ASSIGN_OR_RETURN(auto element, add_length_bounds(list->value_field(), native_type["element"]));
            result = field->WithType(arrow::list(element));
            break;
        }
        case arrow::Type::MAP: {
            if (!native_type.HasMember("key") || !native_type.HasMember("value")) {
                return Status::InvalidArgument("Missing Paimon map key/value");
            }
            auto map = std::static_pointer_cast<arrow::MapType>(field->type());
            ASSIGN_OR_RETURN(auto key, add_length_bounds(map->key_field(), native_type["key"]));
            ASSIGN_OR_RETURN(auto value, add_length_bounds(map->item_field(), native_type["value"]));
            result = field->WithType(std::make_shared<arrow::MapType>(key, value, map->keys_sorted()));
            break;
        }
        case arrow::Type::STRUCT: {
            if (!native_type.HasMember("fields") || !native_type["fields"].IsArray()) break; // VARIANT extension.
            const auto& fields = native_type["fields"];
            if (fields.Size() != field->type()->num_fields())
                return Status::InvalidArgument("Paimon ROW arity mismatch");
            arrow::FieldVector children;
            for (size_t i = 0; i < fields.Size(); ++i) {
                if (!fields[i].IsObject() || !fields[i].HasMember("type")) {
                    return Status::InvalidArgument("Malformed Paimon ROW field");
                }
                ASSIGN_OR_RETURN(auto child, add_length_bounds(field->type()->field(i), fields[i]["type"]));
                children.push_back(std::move(child));
            }
            result = field->WithType(arrow::struct_(children));
            break;
        }
        default:
            break;
        }
    }
    return result;
}

struct FrozenSchema {
    std::shared_ptr<paimon::DataSchema> native;
    std::shared_ptr<arrow::Schema> arrow;
};

struct CheckedSchema {
    std::shared_ptr<paimon::DataSchema> native;
    rapidjson::Document json;
};

StatusOr<CheckedSchema> check_current_schema(const TPaimonTableSink& sink,
                                             const std::shared_ptr<paimon::FileSystem>& fs) {
    ASSIGN_OR_RETURN(auto native,
                     native_result(paimon_compat::load_latest_data_schema(fs, sink.location), "load table schema"));
    // Java 2.0 can relocate data directories; Paimon C++ writes do not implement that layout.
    // Reject it before routing or writer construction, rather than preparing files FE cannot own.
    const auto& native_options = native->Options();
    if (native_options.find("data-file.path-directory") != native_options.end()) {
        return Status::NotSupported("Paimon C++ writes do not support data-file.path-directory");
    }
    auto external = native_options.find("data-file.external-paths");
    if (external != native_options.end() && !external->second.empty()) {
        return Status::NotSupported("Paimon native writes do not support external data paths");
    }
    for (const auto& [key, value] : native_options) {
        if (key.rfind("file-index.", 0) == 0 && key != "file-index.read.enabled" &&
            key != "file-index.in-manifest-threshold" && key != "file-index.format.version") {
            return Status::NotSupported("Paimon native writes do not support file indexes");
        }
    }
    if (sink.__isset.dml_type && sink.dml_type == TPaimonDmlType::DELETE) {
        if (is_option_enabled(native_options, "ignore-delete")) {
            return Status::NotSupported("Paimon DELETE is not supported when table option 'ignore-delete' is true");
        }
    }
    if (sink.__isset.dml_type && sink.dml_type == TPaimonDmlType::UPDATE) {
        if (is_option_enabled(native_options, "deletion-vectors.enabled")) {
            return Status::NotSupported(
                    "Paimon UPDATE is not supported when table option 'deletion-vectors.enabled' is true");
        }
        auto rowkind_field = native_options.find("rowkind.field");
        if (rowkind_field != native_options.end() && !trim_ascii(rowkind_field->second).empty()) {
            return Status::NotSupported("Paimon UPDATE is not supported when table option 'rowkind.field' is set");
        }
    }
    // GetJsonSchema() reserializes Arrow types and loses native string/binary lengths.
    // Compare the complete immutable native schema file instead; the ID comes from LatestSchema.
    std::string json;
    auto schema_path =
            sink.location + (sink.location.back() == '/' ? "" : "/") + "schema/schema-" + std::to_string(native->Id());
    RETURN_IF_ERROR(native_status(fs->ReadFile(schema_path, &json), "read complete native schema"));
    rapidjson::Document expected;
    rapidjson::Document actual;
    expected.Parse(sink.schema_json.data(), sink.schema_json.size());
    actual.Parse(json.data(), json.size());
    if (expected.HasParseError() || actual.HasParseError() || !expected.IsObject() || !actual.IsObject()) {
        return Status::InvalidArgument("Invalid complete Paimon schema JSON");
    }
    // Java injects the table's own exact location as a redundant `path` option. Normalize only
    // that one derived item on both sides; a different path must never redirect the writer.
    for (auto* document : {&expected, &actual}) {
        if (document->HasMember("options") && (*document)["options"].IsObject()) {
            auto& options = (*document)["options"];
            auto path = options.FindMember("path");
            if (path != options.MemberEnd()) {
                if (!path->value.IsString() ||
                    std::string_view(path->value.GetString(), path->value.GetStringLength()) != sink.location) {
                    return Status::InvalidArgument("Paimon schema path differs from its frozen table location");
                }
                options.RemoveMember(path);
            }
        }
    }
    // Object member order/whitespace are not schema changes; arrays and every other native attribute are.
    if (native->Id() != sink.schema_id || expected != actual || native->FieldNames() != sink.column_names ||
        native->PartitionKeys() != sink.partition_columns || native->PrimaryKeys() != sink.primary_key_columns ||
        native->NumBuckets() != sink.bucket_count) {
        return Status::InvalidArgument("Paimon table schema/options changed since FE planning; retry the statement");
    }
    // Empty append bucket keys are intentional: Java hashes an empty BinaryRow, not all fields.
    if (native->BucketKeys() != sink.bucket_columns) {
        return Status::InvalidArgument("Paimon native bucket keys differ from FE's frozen bucket keys");
    }
    return CheckedSchema{std::move(native), std::move(expected)};
}

Status validate_lossless_roundtrip_field(std::string_view operation, std::string_view role, std::string_view col_name,
                                         const std::shared_ptr<arrow::Field>& field) {
    if (field == nullptr || field->type() == nullptr) {
        return Status::InvalidArgument(fmt::format("Missing Paimon {} field '{}'", role, col_name));
    }
    const auto& type = *field->type();
    if (type.id() == arrow::Type::TIMESTAMP) {
        const auto& ts = static_cast<const arrow::TimestampType&>(type);
        if (!ts.timezone().empty()) {
            return Status::NotSupported(
                    fmt::format("Paimon row-level {} does not support {} column '{}' of type TIMESTAMP_LTZ", operation,
                                role, col_name));
        }
        if (ts.unit() == arrow::TimeUnit::NANO) {
            return Status::NotSupported(
                    fmt::format("Paimon row-level {} does not support {} column '{}' with nanosecond precision",
                                operation, role, col_name));
        }
    } else if (type.id() == arrow::Type::LIST) {
        const auto& list = static_cast<const arrow::ListType&>(type);
        return validate_lossless_roundtrip_field(operation, role, col_name, list.value_field());
    } else if (type.id() == arrow::Type::MAP) {
        const auto& map = static_cast<const arrow::MapType&>(type);
        RETURN_IF_ERROR(validate_lossless_roundtrip_field(operation, role, col_name, map.key_field()));
        return validate_lossless_roundtrip_field(operation, role, col_name, map.item_field());
    } else if (type.id() == arrow::Type::STRUCT) {
        for (const auto& child : type.fields()) {
            RETURN_IF_ERROR(validate_lossless_roundtrip_field(operation, role, col_name, child));
        }
    }
    return Status::OK();
}

StatusOr<FrozenSchema> load_frozen_schema(const TPaimonTableSink& sink, const std::shared_ptr<paimon::FileSystem>& fs) {
    ASSIGN_OR_RETURN(auto checked, check_current_schema(sink, fs));
    const auto& expected = checked.json;
    ASSIGN_OR_RETURN(auto c_schema, native_result(checked.native->GetArrowSchema(), "read Arrow schema"));
    ASSIGN_OR_RETURN(auto arrow_schema, arrow_result(arrow::ImportSchema(c_schema.get())));
    if (!expected.HasMember("fields") || !expected["fields"].IsArray() ||
        expected["fields"].Size() != arrow_schema->num_fields()) {
        return Status::InvalidArgument("Paimon schema JSON fields do not match its Arrow schema");
    }
    arrow::FieldVector fields;
    for (size_t i = 0; i < expected["fields"].Size(); ++i) {
        const auto& field = expected["fields"][i];
        if (!field.IsObject() || !field.HasMember("type"))
            return Status::InvalidArgument("Invalid Paimon schema field");
        ASSIGN_OR_RETURN(auto bounded, add_length_bounds(arrow_schema->field(i), field["type"]));
        fields.push_back(std::move(bounded));
    }
    auto result_schema = arrow::schema(std::move(fields), arrow_schema->metadata());
    for (const auto& name : sink.partition_columns) {
        const auto field = result_schema->GetFieldByName(name);
        if (field == nullptr) return Status::InvalidArgument("Missing Paimon partition field");
        switch (field->type()->id()) {
        case arrow::Type::BOOL:
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::STRING:
        case arrow::Type::DATE32:
            break;
        default:
            return Status::NotSupported("Pinned Paimon SDK supports only boolean/integer/string/date partitions");
        }
    }
    if (sink.__isset.dml_type && sink.dml_type == TPaimonDmlType::DELETE) {
        for (const auto& pk : sink.primary_key_columns) {
            RETURN_IF_ERROR(
                    validate_lossless_roundtrip_field("DELETE", "primary key", pk, result_schema->GetFieldByName(pk)));
        }
        const auto& native_options = checked.native->Options();
        auto seq_it = native_options.find("sequence.field");
        if (seq_it != native_options.end() && !seq_it->second.empty()) {
            std::string_view remaining = seq_it->second;
            while (!remaining.empty()) {
                const auto comma = remaining.find(',');
                auto token = comma == std::string_view::npos ? remaining : remaining.substr(0, comma);
                remaining = comma == std::string_view::npos ? std::string_view{} : remaining.substr(comma + 1);
                std::string trimmed = trim_ascii(token);
                if (!trimmed.empty()) {
                    RETURN_IF_ERROR(validate_lossless_roundtrip_field("DELETE", "sequence.field", trimmed,
                                                                      result_schema->GetFieldByName(trimmed)));
                }
            }
        }
    } else if (sink.__isset.dml_type && sink.dml_type == TPaimonDmlType::UPDATE) {
        for (const auto& field : result_schema->fields()) {
            RETURN_IF_ERROR(validate_lossless_roundtrip_field("UPDATE", "table", field->name(), field));
        }
    }
    return FrozenSchema{std::move(checked.native), std::move(result_schema)};
}

// The SDK accepts raw canonical values and performs partition path escaping itself. In particular,
// do not URL-encode values here (that would double-escape '/', '=', '%' and non-ASCII strings).
StatusOr<std::string> partition_value(const std::shared_ptr<arrow::Array>& array, int64_t row,
                                      const std::string& default_name) {
    if (array->IsNull(row)) return default_name;
    switch (array->type_id()) {
    case arrow::Type::BOOL:
        return std::string(std::static_pointer_cast<arrow::BooleanArray>(array)->Value(row) ? "true" : "false");
    case arrow::Type::INT8:
        return std::to_string(std::static_pointer_cast<arrow::Int8Array>(array)->Value(row));
    case arrow::Type::INT16:
        return std::to_string(std::static_pointer_cast<arrow::Int16Array>(array)->Value(row));
    case arrow::Type::INT32:
        return std::to_string(std::static_pointer_cast<arrow::Int32Array>(array)->Value(row));
    case arrow::Type::INT64:
        return std::to_string(std::static_pointer_cast<arrow::Int64Array>(array)->Value(row));
    case arrow::Type::DATE32: {
        ASSIGN_OR_RETURN(auto scalar, arrow_result(array->GetScalar(row)));
        return scalar->ToString(); // ISO yyyy-mm-dd; SDK parses DATE from this, even in legacy path mode.
    }
    case arrow::Type::STRING: {
        std::string value(std::static_pointer_cast<arrow::StringArray>(array)->GetView(row));
        if (value.empty() || std::all_of(value.begin(), value.end(), [](unsigned char c) { return std::isspace(c); })) {
            // Native 0.4 GeneratePartitionVector canonicalizes these to its NULL directory.
            // Never silently collapse a nonnull SQL string partition into the NULL partition.
            return Status::NotSupported("Pinned Paimon SDK cannot preserve empty/whitespace-only string partitions");
        }
        if (value == default_name) {
            return Status::InvalidArgument("Paimon partition string equals the reserved default partition name");
        }
        return value;
    }
    default:
        return Status::NotSupported("Pinned Paimon SDK does not support this partition type: " +
                                    array->type()->ToString());
    }
}

StatusOr<int64_t> positive_option(const std::map<std::string, std::string>& options, const char* name, int64_t fallback,
                                  int64_t maximum) {
    auto it = options.find(name);
    if (it == options.end()) return fallback;
    int64_t value = 0;
    auto parsed = std::from_chars(it->second.data(), it->second.data() + it->second.size(), value);
    if (parsed.ec != std::errc() || parsed.ptr != it->second.data() + it->second.size() || value <= 0 ||
        value > maximum) {
        return Status::InvalidArgument(std::string("Invalid Paimon writer bound: ") + name);
    }
    return value;
}

StatusOr<int64_t> memory_size(std::string text) {
    auto first = text.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) return Status::InvalidArgument("Invalid Paimon write-buffer-size");
    text.erase(0, first);
    size_t end = 0;
    while (end < text.size() && std::isdigit(static_cast<unsigned char>(text[end]))) ++end;
    if (end == 0) return Status::InvalidArgument("Invalid Paimon write-buffer-size");
    int64_t value = 0;
    auto parsed = std::from_chars(text.data(), text.data() + end, value);
    std::string unit;
    for (size_t i = end; i < text.size(); ++i) {
        if (!std::isspace(static_cast<unsigned char>(text[i])))
            unit += std::tolower(static_cast<unsigned char>(text[i]));
    }
    int64_t multiplier = 1;
    if (unit == "k" || unit == "kb" || unit == "kibibytes")
        multiplier = 1024;
    else if (unit == "m" || unit == "mb" || unit == "mebibytes")
        multiplier = 1024 * 1024;
    else if (unit == "g" || unit == "gb" || unit == "gibibytes")
        multiplier = 1024L * 1024 * 1024;
    else if (unit == "t" || unit == "tb" || unit == "tebibytes")
        multiplier = 1024L * 1024 * 1024 * 1024;
    else if (!unit.empty() && unit != "b" && unit != "bytes")
        return Status::InvalidArgument("Invalid Paimon memory size unit");
    if (parsed.ec != std::errc() || value <= 0 || value > std::numeric_limits<int64_t>::max() / multiplier) {
        return Status::InvalidArgument("Invalid Paimon write-buffer-size");
    }
    return value * multiplier;
}

class NativeSinkMemoryManager final : public connector::SinkOperatorMemoryManager {
public:
    explicit NativeSinkMemoryManager(std::shared_ptr<std::atomic<int64_t>> occupied) : _occupied(std::move(occupied)) {}
    bool kill_victim() override { return false; } // PrepareCommit is one-shot, NEVER a memory-pressure flush.
    int64_t update_releasable_memory() override { return 0; }
    int64_t update_writer_occupied_memory() override { return _occupied->load(); }
    int64_t releasable_memory() const override { return 0; }
    int64_t writer_occupied_memory() const override { return _occupied->load(); }

private:
    std::shared_ptr<std::atomic<int64_t>> _occupied;
};

} // namespace

namespace {
// The function receives only bucket-key types. No catalog, path, credentials or table IO is needed.
StatusOr<std::shared_ptr<arrow::Field>> bucket_field(const std::string& name, const rapidjson::Value& type,
                                                     size_t depth = 0) {
    if (depth > 128) return Status::InvalidArgument("Paimon bucket type nesting limit exceeded");
    bool nullable = true;
    std::shared_ptr<arrow::DataType> result;
    if (type.IsObject()) {
        if (!type.HasMember("type") || !type["type"].IsString()) {
            return Status::InvalidArgument("Invalid Paimon bucket complex type");
        }
        if (type.HasMember("nullable") && type["nullable"].IsBool()) nullable = type["nullable"].GetBool();
        std::string kind = type["type"].GetString();
        if (kind.ends_with(" NOT NULL")) {
            nullable = false;
            kind.resize(kind.size() - 9);
        }
        if (kind == "ARRAY" && type.HasMember("element")) {
            ASSIGN_OR_RETURN(auto element, bucket_field("element", type["element"], depth + 1));
            result = arrow::list(element);
        } else if (kind == "MAP" && type.HasMember("key") && type.HasMember("value")) {
            ASSIGN_OR_RETURN(auto key, bucket_field("key", type["key"], depth + 1));
            ASSIGN_OR_RETURN(auto value, bucket_field("value", type["value"], depth + 1));
            result = std::make_shared<arrow::MapType>(key->WithNullable(false), value);
        } else if (kind == "ROW" && type.HasMember("fields") && type["fields"].IsArray()) {
            arrow::FieldVector fields;
            for (const auto& field : type["fields"].GetArray()) {
                if (!field.IsObject() || !field.HasMember("name") || !field["name"].IsString() ||
                    !field.HasMember("type"))
                    return Status::InvalidArgument("Invalid Paimon bucket ROW field");
                ASSIGN_OR_RETURN(auto child, bucket_field(field["name"].GetString(), field["type"], depth + 1));
                fields.push_back(std::move(child));
            }
            result = arrow::struct_(std::move(fields));
        } else {
            return Status::NotSupported("Unsupported Paimon bucket complex type");
        }
    } else if (type.IsString()) {
        std::string text = type.GetString();
        const std::string suffix = " NOT NULL";
        if (text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0) {
            nullable = false;
            text.resize(text.size() - suffix.size());
        }
        auto open = text.find('(');
        auto kind = text.substr(0, open);
        if (kind == "BOOLEAN")
            result = arrow::boolean();
        else if (kind == "TINYINT")
            result = arrow::int8();
        else if (kind == "SMALLINT")
            result = arrow::int16();
        else if (kind == "INT")
            result = arrow::int32();
        else if (kind == "BIGINT")
            result = arrow::int64();
        else if (kind == "FLOAT")
            result = arrow::float32();
        else if (kind == "DOUBLE")
            result = arrow::float64();
        else if (kind == "DATE")
            result = arrow::date32();
        else if (kind == "STRING" || kind == "CHAR" || kind == "VARCHAR")
            result = arrow::utf8();
        else if (kind == "BINARY" || kind == "VARBINARY" || kind == "BYTES")
            result = arrow::binary();
        else if (kind == "VARIANT") {
            auto metadata = std::make_shared<arrow::KeyValueMetadata>();
            RETURN_IF_ERROR(arrow_status(metadata->Set("paimon.extension.type", "paimon.type.variant")));
            return arrow::field(name,
                                arrow::struct_({arrow::field("value", arrow::binary(), false),
                                                arrow::field("metadata", arrow::binary(), false)}),
                                nullable, metadata);
        } else if (kind == "DECIMAL") {
            int precision = 0, scale = 0;
            if (std::sscanf(text.c_str(), "DECIMAL(%d, %d)", &precision, &scale) != 2 || precision < 1 ||
                precision > 38 || scale < 0 || scale > precision) {
                return Status::InvalidArgument("Invalid Paimon bucket decimal type");
            }
            result = arrow::decimal128(precision, scale);
        } else if (kind == "TIMESTAMP" || kind == "TIMESTAMP_LTZ") {
            int precision = -1;
            if (open == std::string::npos || std::sscanf(text.c_str() + open, "(%d)", &precision) != 1 ||
                (precision != 0 && precision != 3 && precision != 6 && precision != 9)) {
                return Status::InvalidArgument("Invalid Paimon bucket timestamp precision");
            }
            auto unit = precision == 0
                                ? arrow::TimeUnit::SECOND
                                : precision == 3 ? arrow::TimeUnit::MILLI
                                                 : precision == 6 ? arrow::TimeUnit::MICRO : arrow::TimeUnit::NANO;
            result = arrow::timestamp(unit, kind == "TIMESTAMP_LTZ" ? "UTC" : "");
        } else {
            return Status::NotSupported("Unsupported Paimon bucket key type");
        }
    } else
        return Status::InvalidArgument("Invalid Paimon bucket type");
    return add_length_bounds(arrow::field(name, result, nullable), type);
}

StatusOr<paimon::FieldType> bucket_native_type(const std::shared_ptr<arrow::DataType>& type) {
    switch (type->id()) {
    case arrow::Type::BOOL:
        return paimon::FieldType::BOOLEAN;
    case arrow::Type::INT8:
        return paimon::FieldType::TINYINT;
    case arrow::Type::INT16:
        return paimon::FieldType::SMALLINT;
    case arrow::Type::INT32:
        return paimon::FieldType::INT;
    case arrow::Type::INT64:
        return paimon::FieldType::BIGINT;
    case arrow::Type::FLOAT:
        return paimon::FieldType::FLOAT;
    case arrow::Type::DOUBLE:
        return paimon::FieldType::DOUBLE;
    case arrow::Type::STRING:
        return paimon::FieldType::STRING;
    case arrow::Type::BINARY:
        return paimon::FieldType::BINARY;
    case arrow::Type::DECIMAL128:
        return paimon::FieldType::DECIMAL;
    case arrow::Type::DATE32:
        return paimon::FieldType::DATE;
    case arrow::Type::TIMESTAMP:
        return paimon::FieldType::TIMESTAMP;
    case arrow::Type::LIST:
        return paimon::FieldType::ARRAY;
    case arrow::Type::MAP:
        return paimon::FieldType::MAP;
    case arrow::Type::STRUCT:
        return paimon::FieldType::STRUCT;
    default:
        return Status::NotSupported("Unsupported Paimon bucket field type");
    }
}

class NativeBucketCalculator final : public PaimonBucketCalculator {
public:
    Status init(const std::string& configuration, const TypeDescriptor& keys, MemTracker* tracker) override {
        try {
            calculator.reset();
            schema.reset();
            types.clear();
            zone.clear();
            count = 0;
            rapidjson::Document config;
            config.Parse<rapidjson::kParseIterativeFlag>(configuration.data(), configuration.size());
            if (config.HasParseError() || !config.IsObject() || !config.HasMember("version") ||
                !config["version"].IsInt() || config["version"].GetInt() != 1 || !config.HasMember("bucket_count") ||
                !config["bucket_count"].IsInt() || config["bucket_count"].GetInt() <= 0 || !config.HasMember("is_pk") ||
                !config["is_pk"].IsBool() || !config.HasMember("fields") || !config["fields"].IsArray() ||
                !config.HasMember("algorithm") || !config["algorithm"].IsString() || !config.HasMember("time_zone") ||
                !config["time_zone"].IsString() || !config.HasMember("memory_limit") ||
                !config["memory_limit"].IsString()) {
                return Status::InvalidArgument("Invalid Paimon bucket function configuration");
            }
            count = config["bucket_count"].GetInt();
            const auto& fields = config["fields"];
            if (keys.type != TYPE_STRUCT || fields.Size() > 4096 ||
                (fields.Size() > 0 && fields.Size() != keys.children.size())) {
                return Status::InvalidArgument("Paimon bucket key arity mismatch");
            }
            std::map<std::string, std::string> limits{{"memory", config["memory_limit"].GetString()}};
            ASSIGN_OR_RETURN(auto limit, positive_option(limits, "memory", 256L << 20, 4L << 30));
            auto budget = std::make_shared<WriteMemoryBudget>(limit);
            pool = std::make_shared<WriteNativePool>(tracker, budget);
            arrow_pool = std::make_unique<WriteArrowPool>(tracker, budget);
            arrow::FieldVector arrow_fields;
            for (size_t i = 0; i < fields.Size(); ++i) {
                const auto& field = fields[i];
                if (!field.IsObject() || !field.HasMember("name") || !field["name"].IsString() ||
                    !field.HasMember("type"))
                    return Status::InvalidArgument("Invalid Paimon bucket field");
                ASSIGN_OR_RETURN(auto converted, bucket_field(field["name"].GetString(), field["type"]));
                arrow_fields.push_back(std::move(converted));
                types.push_back(keys.children[i]);
            }
            schema = arrow::schema(std::move(arrow_fields));
            zone = config["time_zone"].GetString();
            auto algorithm = std::string(config["algorithm"].GetString());
            std::transform(algorithm.begin(), algorithm.end(), algorithm.begin(),
                           [](unsigned char c) { return std::tolower(c); });
            bool pk = config["is_pk"].GetBool();
            if (algorithm == "default") {
                ASSIGN_OR_RETURN(calculator, native_result(paimon::BucketIdCalculator::Create(pk, count, pool),
                                                           "create bucket calculator"));
            } else if (algorithm == "mod") {
                if (schema->num_fields() != 1) return Status::InvalidArgument("MOD bucket function requires one key");
                ASSIGN_OR_RETURN(auto type, bucket_native_type(schema->field(0)->type()));
                ASSIGN_OR_RETURN(calculator, native_result(paimon::BucketIdCalculator::CreateMod(pk, count, type, pool),
                                                           "create MOD calculator"));
            } else if (algorithm == "hive") {
                std::vector<paimon::HiveFieldInfo> info;
                for (const auto& field : schema->fields()) {
                    ASSIGN_OR_RETURN(auto type, bucket_native_type(field->type()));
                    if (field->type()->id() == arrow::Type::DECIMAL128) {
                        auto decimal = std::static_pointer_cast<arrow::Decimal128Type>(field->type());
                        info.emplace_back(type, decimal->precision(), decimal->scale());
                    } else
                        info.emplace_back(type);
                }
                ASSIGN_OR_RETURN(calculator,
                                 native_result(paimon::BucketIdCalculator::CreateHive(pk, count, info, pool),
                                               "create HIVE calculator"));
            } else
                return Status::NotSupported("Unsupported Paimon bucket algorithm");
            return Status::OK();
        } catch (const std::bad_alloc&) {
            return Status::MemoryLimitExceeded("Paimon bucket initialization allocation failed");
        } catch (const std::exception&) {
            return Status::InvalidArgument("Paimon bucket initialization failed");
        }
    }

    StatusOr<ColumnPtr> calculate(const ColumnPtr& keys) override {
        try {
            if (calculator == nullptr) {
                return Status::InvalidArgument("Paimon bucket calculator is not initialized");
            }
            const Column* input = keys.get();
            bool constant = input->is_constant();
            while (input->is_constant()) input = down_cast<const ConstColumn*>(input)->data_column().get();
            const auto* structure = dynamic_cast<const StructColumn*>(input);
            if (structure == nullptr || structure->fields_size() < types.size()) {
                return Status::InvalidArgument("Paimon bucket requires a nonnull key STRUCT");
            }
            auto result = Int32Column::create();
            result->resize(keys->size());
            std::shared_ptr<arrow::RecordBatch> batch;
            if (types.empty())
                batch = arrow::RecordBatch::Make(schema, keys->size(), std::vector<std::shared_ptr<arrow::Array>>{});
            else {
                Columns columns;
                for (size_t i = 0; i < types.size(); ++i)
                    columns.push_back(constant ? ConstColumn::create(structure->fields()[i], keys->size())
                                               : structure->fields()[i]);
                ASSIGN_OR_RETURN(batch, paimon_write_columns_to_arrow(columns, types, schema, zone, arrow_pool.get()));
            }
            ArrowArray array{};
            ArrowSchema c_schema{};
            RETURN_IF_ERROR(arrow_status(arrow::ExportRecordBatch(*batch, &array, &c_schema)));
            RETURN_IF_ERROR(native_status(calculator->CalculateBucketIds(&array, &c_schema, result->get_data().data()),
                                          "calculate buckets"));
            for (auto id : result->get_data()) {
                if (id < 0 || id >= count) return Status::InvalidArgument("Paimon bucket id is out of range");
            }
            return result;
        } catch (const std::bad_alloc&) {
            return Status::MemoryLimitExceeded("Paimon bucket allocation failed");
        } catch (const std::exception&) {
            return Status::InternalError("Paimon bucket calculation failed");
        }
    }

private:
    std::shared_ptr<paimon::MemoryPool> pool;
    std::unique_ptr<WriteArrowPool> arrow_pool;
    std::unique_ptr<paimon::BucketIdCalculator> calculator;
    std::shared_ptr<arrow::Schema> schema;
    std::vector<TypeDescriptor> types;
    std::string zone;
    int32_t count = 0;
};
} // namespace

extern "C" PaimonBucketCalculator* starrocks_paimon_bucket_calculator_v1() {
    return new (std::nothrow) NativeBucketCalculator();
}

namespace connector {

class PaimonChunkSink::Impl {
public:
    Impl(std::shared_ptr<PaimonChunkSinkContext> context, int32_t driver_id)
            : context(std::move(context)), driver_id(driver_id) {}
    ~Impl() {
        wait();
        // The operator owns the memory-manager registration; it may already be destroyed.
        memory = nullptr;
        try {
            if (!handed_off) cleanup();
            if (state() != nullptr) ExprExecutor::close(exprs, state());
        } catch (const std::exception&) {
            LOG(WARNING) << "Paimon unpublished writer cleanup failed during destruction";
        }
    }

    RuntimeState* state() const { return context ? context->runtime_state : nullptr; }

    Status init(RuntimeProfile* profile, SinkMemoryManager* manager) {
        if (!context || !state() || !context->executor || !manager || !profile) {
            return Status::InvalidArgument(
                    "Paimon sink requires runtime, bounded executor, profile and memory manager");
        }
        ASSIGN_OR_RETURN(auto contract, validate_contract(context->sink));
        write_mode = contract.write_mode;
        dml_type = contract.dml_type;
        if (context->output_exprs.size() != context->sink.column_names.size()) {
            return Status::InvalidArgument("Paimon sink output must contain every native field in schema order");
        }
        const int32_t commit_version = paimon::CommitMessage::CurrentVersion();
        if (commit_version != kExpectedPaimonCommitSerializerVersion) {
            return Status::NotSupported(
                    fmt::format("Paimon writer requires pinned SDK commit serializer version {}, got {}",
                                kExpectedPaimonCommitSerializerVersion, commit_version));
        }
        this->profile = profile;
        profile->add_info_string("PaimonWriter", fmt::format("native-cpp/protocol-{}; FE publishes snapshots",
                                                             context->sink.writer_protocol_version));
        profile->add_info_string("PaimonDmlType", _TPaimonDmlType_VALUES_TO_NAMES.at(dml_type));
        profile->add_info_string("PaimonWriteOnly", "true (operation-local; existing files are never compacted)");
        profile->add_info_string("PaimonCommitPhase", "WRITING");
        write_time = ADD_TIMER(profile, "WriteFileTime");
        prepare_time = ADD_TIMER(profile, "CommitFileTime");
        convert_time = ADD_TIMER(profile, "PaimonArrowConvertTime");
        writers_counter = ADD_COUNTER(profile, "PartitionWriters", TUnit::UNIT);
        files_counter = ADD_COUNTER(profile, "WriteFiles", TUnit::UNIT);
        rows_counter = ADD_COUNTER(profile, "WriteFileRecords", TUnit::UNIT);
        bytes_counter = ADD_COUNTER(profile, "WriteFileBytes", TUnit::BYTES);
        batches_counter = ADD_COUNTER(profile, "PaimonWriteBatches", TUnit::UNIT);
        native_threads_counter = ADD_COUNTER(profile, "NativeBackgroundThreads", TUnit::UNIT);
        profile->add_info_string("NativeBackgroundThreadsMeaning",
                                 "per-driver bound: SDK compaction 4 + supplied executor 1");
        auto memory_manager = std::make_unique<NativeSinkMemoryManager>(occupied);
        memory = memory_manager.get();
        manager->register_child_manager(std::move(memory_manager));
        ASSIGN_OR_RETURN(max_writers,
                         positive_option(context->sink.options, "starrocks.paimon.max-active-writers", 64, 4096));
        ASSIGN_OR_RETURN(max_memory, positive_option(context->sink.options, "starrocks.paimon.max-writer-memory-bytes",
                                                     256L * 1024 * 1024, 4L * 1024 * 1024 * 1024));
        profile->add_info_string("PaimonMaxActiveWriters", std::to_string(max_writers));
        ASSIGN_OR_RETURN(fs, FileSystemFactory::CreateUniqueFromString(context->sink.location,
                                                                       FSOptions(&context->sink.cloud_configuration)));
        files = std::make_shared<PaimonWriteFileTracker>(fs.get());
        native_fs = PaimonFileSystem::create_for_write(files);
        ASSIGN_OR_RETURN(schema, load_frozen_schema(context->sink, native_fs));
        if (max_memory < 2L * 1024 * 1024) {
            return Status::InvalidArgument("Paimon per-driver writer memory bound must be at least 2 MiB");
        }
        auto budget = std::make_shared<WriteMemoryBudget>(max_memory);
        native_pool = std::make_shared<WriteNativePool>(state()->query_mem_tracker_ptr().get(), budget);
        arrow_pool = std::make_unique<WriteArrowPool>(state()->query_mem_tracker_ptr().get(), budget);
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(&expr_pool, context->output_exprs, &exprs, state()));
        RETURN_IF_ERROR(ExprExecutor::prepare(exprs, state()));
        RETURN_IF_ERROR(ExprExecutor::open(exprs, state()));
        initialized = true;
        return Status::OK();
    }

    Status ensure_writer() {
        if (writer) return Status::OK();
        // FileStoreWrite::Create reopens LatestSchema itself. Check before AND after its creation,
        // and again before first Write, so it cannot silently adopt an altered native schema.
        RETURN_IF_ERROR(check_current_schema(context->sink, native_fs).status());
        std::map<std::string, std::string> options = schema.native->Options();
        for (const auto& [key, value] : context->sink.options) {
            if (key.rfind("starrocks.paimon.", 0) == 0) continue;
            // Java's table constructor injects its exact location into operation options.
            // Never allow a different path to redirect native data files.
            if (key == "path" && value == context->sink.location) continue;
            auto it = options.find(key);
            if (it == options.end() || it->second != value) {
                return Status::InvalidArgument("Paimon operation options may not override frozen table options");
            }
        }
        int64_t buffer = 64L * 1024 * 1024;
        auto it = options.find("write-buffer-size");
        if (it != options.end()) {
            ASSIGN_OR_RETURN(buffer, memory_size(it->second));
        }
        buffer = std::min(buffer, max_memory / 2);
        options["write-buffer-size"] = std::to_string(buffer) + " b";
        options["write-only"] = "true";
        options["write-buffer-spillable"] = "false"; // No uncontrolled native spill threads/temp paths.
        profile->add_info_string("PaimonEffectiveWriteBufferBytes", std::to_string(buffer));
        profile->add_info_string("PaimonWriterMemoryLimitBytes", std::to_string(max_memory));
        // Public 0.4 also creates a four-thread compaction executor in write-only mode.
        ASSIGN_OR_RETURN(native_executor,
                         native_result(paimon::CreateDefaultExecutor(1), "create bounded native executor"));
        paimon::WriteContextBuilder builder(context->sink.location, context->sink.commit_user);
        builder.WithMemoryPool(native_pool)
                .WithFileSystem(native_fs)
                .WithExecutor(native_executor)
                .WithIgnorePreviousFiles(write_mode != TPaimonOverwriteMode::APPEND ||
                                         context->sink.primary_key_columns.empty())
                .WithStreamingMode(false)
                .SetWriteBufferSpillThreadNumber(0)
                .SetOptions(options);
        ASSIGN_OR_RETURN(auto write_context, native_result(builder.Finish(), "build write context"));
        ASSIGN_OR_RETURN(writer,
                         native_result(paimon::FileStoreWrite::Create(std::move(write_context)), "create writer"));
        COUNTER_SET(native_threads_counter, int64_t{5});
        return check_current_schema(context->sink, native_fs).status();
    }

    Status add(const ChunkPtr& chunk) {
        RETURN_IF_ERROR(get_status());
        if (!initialized || finishing) return Status::InvalidArgument("Paimon add outside the writing phase");
        if (!chunk || chunk->num_rows() == 0) return Status::OK();
        RETURN_IF_CANCELLED(state());
        RETURN_IF_ERROR(ensure_writer());
        std::shared_ptr<arrow::RecordBatch> batch;
        {
            SCOPED_TIMER(convert_time);
            ASSIGN_OR_RETURN(batch, paimon_write_chunk_to_arrow(chunk, exprs, schema.arrow, context->sink.time_zone,
                                                                arrow_pool.get()));
        }
        RETURN_IF_ERROR(check_memory());
        std::vector<int32_t> ids(batch->num_rows(), 0);
        if (context->sink.bucket_count > 0) {
            const auto slot = context->sink.routing_bucket_slot_id;
            if (!chunk->is_slot_exist(slot)) return Status::InvalidArgument("Paimon routed bucket column is missing");
            const auto& route = chunk->get_column_by_slot_id(slot);
            const auto* data = ColumnHelper::get_data_column(route.get());
            if (dynamic_cast<const Int32Column*>(data) == nullptr)
                return Status::InvalidArgument("Paimon bucket route must be INT");
            for (size_t row = 0; row < ids.size(); ++row) {
                const auto value = route->get(row);
                if (value.is_null()) return Status::InvalidArgument("Paimon bucket route must not be null");
                const int32_t bucket = value.get_int32();
                if (bucket < 0 || bucket >= context->sink.bucket_count) {
                    return Status::InvalidArgument("Paimon bucket route is out of range");
                }
                ids[row] = bucket;
            }
        }
        using Group = std::pair<std::map<std::string, std::string>, int32_t>;
        std::map<Group, std::vector<int64_t>> group_rows;
        if (batch->num_rows() > max_memory / static_cast<int64_t>(sizeof(Group))) {
            return Status::MemoryLimitExceeded("Paimon routing groups exceed the per-driver writer bound");
        }
        auto all_groups = active_groups;
        std::string default_name = "__DEFAULT_PARTITION__";
        auto default_it = schema.native->Options().find("partition.default-name");
        if (default_it != schema.native->Options().end()) default_name = default_it->second;
        if (default_name.empty()) return Status::InvalidArgument("Paimon default partition name cannot be empty");
        for (int64_t row = 0; row < batch->num_rows(); ++row) {
            std::map<std::string, std::string> partition;
            for (const auto& name : context->sink.partition_columns) {
                const auto index = batch->schema()->GetFieldIndex(name);
                if (index < 0) return Status::InvalidArgument("Paimon partition column is missing");
                ASSIGN_OR_RETURN(auto value, partition_value(batch->column(index), row, default_name));
                partition.emplace(name, std::move(value));
            }
            for (const auto& [name, value] : context->sink.static_partition) {
                auto it = partition.find(name);
                if (it == partition.end() || it->second != value) {
                    return Status::InvalidArgument("Paimon input does not match the static partition specification");
                }
            }
            auto [group, inserted] = group_rows.try_emplace(Group{std::move(partition), ids[row]});
            if (inserted) {
                all_groups.insert(group->first);
                if (all_groups.size() > max_writers) {
                    return Status::MemoryLimitExceeded(
                            "Paimon max-active-writers exceeded; increase the per-driver bound or sink DOP");
                }
            }
            group->second.push_back(row);
        }
        if (row_count == 0) {
            RETURN_IF_ERROR(check_current_schema(context->sink, native_fs).status());
        }
        SCOPED_TIMER(write_time);
        for (const auto& [group, rows] : group_rows) {
            const auto count = static_cast<int64_t>(rows.size());
            std::shared_ptr<arrow::RecordBatch> grouped_batch;
            if (rows.back() - rows.front() + 1 == count) {
                grouped_batch = batch->Slice(rows.front(), count);
            } else {
                // Gather interleaved rows in input order so PK updates within a bucket stay ordered.
                arrow::Int64Builder index_builder(arrow_pool.get());
                RETURN_IF_ERROR(arrow_status(index_builder.AppendValues(rows)));
                ASSIGN_OR_RETURN(auto indices, arrow_result(index_builder.Finish()));
                arrow::compute::ExecContext exec_context(arrow_pool.get());
                ASSIGN_OR_RETURN(auto selected,
                                 arrow_result(arrow::compute::Take(
                                         batch, indices, arrow::compute::TakeOptions::Defaults(), &exec_context)));
                grouped_batch = selected.record_batch();
            }
            ArrowArray array{};
            RETURN_IF_ERROR(arrow_status(arrow::ExportRecordBatch(*grouped_batch, &array)));
            paimon::RecordBatchBuilder builder(&array); // Takes ownership of the C export.
            builder.SetPartition(group.first).SetBucket(group.second);
            if (dml_type != TPaimonDmlType::INSERT) {
                std::vector<paimon::RecordBatch::RowKind> row_kinds(count, to_native_row_kind(dml_type));
                builder.SetRowKinds(row_kinds);
            }
            ASSIGN_OR_RETURN(auto native_batch, native_result(builder.Finish(), "build full-row batch"));
            RETURN_IF_ERROR(native_status(writer->Write(std::move(native_batch)), "write full-row batch"));
            COUNTER_UPDATE(batches_counter, 1);
            row_count += count;
            RETURN_IF_ERROR(check_memory());
        }
        active_groups = std::move(all_groups);
        COUNTER_SET(writers_counter, static_cast<int64_t>(active_groups.size()));
        return Status::OK();
    }

    Status check_memory() {
        const auto bytes = static_cast<int64_t>(native_pool->CurrentUsage()) + arrow_pool->bytes_allocated();
        occupied->store(bytes);
        if (bytes > max_memory)
            return Status::MemoryLimitExceeded("Paimon per-driver native writer memory bound exceeded");
        return state()->check_mem_limit("Paimon native writer");
    }

    Status prepare_commit() {
        RETURN_IF_CANCELLED(state());
        SCOPED_TIMER(prepare_time);
        std::vector<std::shared_ptr<paimon::CommitMessage>> messages;
        if (writer) {
            RETURN_IF_ERROR(check_current_schema(context->sink, native_fs).status());
            ASSIGN_OR_RETURN(messages, native_result(writer->PrepareCommit(), "prepare commit"));
        }
        // Drivers that validated their schema in init but saw no rows still send an empty prepare marker.
        ASSIGN_OR_RETURN(auto serialized, native_result(paimon::CommitMessage::SerializeList(messages, native_pool),
                                                        "serialize commit list"));
        if (writer) {
            RETURN_IF_ERROR(native_status(writer->Close(), "close prepared writer"));
            writer.reset();
            native_executor->ShutdownNow();
        }
        // Cancellation before handoff is still unambiguously unpublished. Once recorded below,
        // FE owns abort/commit: a later client cancellation must NEVER delete these data files.
        RETURN_IF_CANCELLED(state());
        TPaimonCommitInfo info;
        info.__set_operation_id(context->sink.operation_id);
        info.__set_producer_id(print_id(state()->fragment_instance_id()) + ":" + std::to_string(driver_id));
        info.__set_attempt_id(0);
        info.__set_serializer_version(kPaimonWireCommitSerializerVersion);
        info.__set_commit_messages(serialized);
        info.__set_schema_id(context->sink.schema_id);
        info.__set_table_identity(context->sink.table_identity);
        info.__set_row_count(row_count);
        auto owned = files->owned_files();
        info.__set_owned_files(owned);
        info.__set_prepare_complete(true);
        ASSIGN_OR_RETURN(auto bytes, files->owned_file_bytes());
        TSinkCommitInfo commit;
        commit.__set_paimon_commit_info(info);
        state()->add_sink_commit_info(commit);
        handed_off = true; // FE owns publication and cleanup after handoff.
        state()->update_num_rows_load_sink(row_count);
        state()->update_num_bytes_load_sink(bytes);
        COUNTER_SET(files_counter, static_cast<int64_t>(owned.size()));
        COUNTER_SET(rows_counter, row_count);
        COUNTER_SET(bytes_counter, bytes);
        occupied->store(0);
        profile->add_info_string("PaimonCommitPhase", "PREPARED_FE_OWNS_COMMIT_OR_ABORT");
        return Status::OK();
    }

    Status finish() {
        if (finishing) return get_status();
        finishing = true; // Even an already-failed driver must leave pending_finish once cancelled.
        RETURN_IF_ERROR(get_status());
        if (!initialized) return Status::InvalidArgument("Paimon finish before initialization");
        {
            std::lock_guard<std::mutex> lock(mutex);
            pending = true;
        }
        bool accepted = false;
        try {
            accepted = context->executor->try_offer([this]() {
                DeferOp completion([this]() {
                    std::lock_guard<std::mutex> lock(mutex);
                    pending = false;
                    condition.notify_all(); // No callback access to this after releasing the lock.
                });
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(state()->query_mem_tracker_ptr().get());
                Status result;
                try {
                    result = prepare_commit();
                } catch (const std::bad_alloc&) {
                    result = Status::MemoryLimitExceeded("Paimon prepare allocation failed");
                } catch (const std::exception&) {
                    result = Status::InternalError("Paimon prepare failed");
                }
                if (!result.ok()) {
                    set_status(result);
                    try {
                        cleanup();
                        profile->add_info_string("PaimonCommitPhase", "FAILED_BE_ROLLBACK");
                    } catch (const std::exception&) {
                        // completion still drains pending_finish; destructor retries unpublished cleanup.
                        set_status(Status::IOError("Paimon unpublished cleanup failed"));
                    }
                }
            });
        } catch (const std::bad_alloc&) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                pending = false;
            }
            condition.notify_all();
            auto failure = Status::MemoryLimitExceeded("Cannot schedule Paimon prepare task");
            set_status(failure);
            return failure;
        } catch (const std::exception&) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                pending = false;
            }
            condition.notify_all();
            auto failure = Status::InternalError("Cannot schedule Paimon prepare task");
            set_status(failure);
            return failure;
        }
        if (!accepted) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                pending = false;
            }
            condition.notify_all();
            auto failure = Status::ServiceUnavailable("Paimon sink I/O executor queue is full or stopped");
            set_status(failure);
            return failure;
        }
        return Status::OK();
    }

    void wait() {
        std::unique_lock<std::mutex> lock(mutex);
        condition.wait(lock, [this]() { return !pending; });
    }
    bool finished() {
        std::lock_guard<std::mutex> lock(mutex);
        return finishing && !pending;
    }
    Status get_status() {
        std::lock_guard<std::mutex> lock(mutex);
        return failure;
    }
    void set_status(const Status& status) {
        std::lock_guard<std::mutex> lock(mutex);
        if (failure.ok()) failure = status;
    }
    void cleanup() {
        if (handed_off) return;
        if (writer) {
            auto status = native_status(writer->Close(), "close unpublished writer");
            writer.reset();
            if (!status.ok()) set_status(status);
        }
        if (native_executor) native_executor->ShutdownNow();
        if (files) {
            auto status = files->rollback();
            if (!status.ok()) {
                set_status(Status::IOError("Paimon unpublished-file rollback failed"));
                LOG(WARNING) << "Paimon unpublished-file rollback failed; retry cleanup through the attempt owner";
            }
        }
        occupied->store(0);
    }

    std::shared_ptr<PaimonChunkSinkContext> context;
    int32_t driver_id;
    TPaimonOverwriteMode::type write_mode = TPaimonOverwriteMode::APPEND;
    TPaimonDmlType::type dml_type = TPaimonDmlType::INSERT;
    ObjectPool expr_pool;
    std::vector<ExprContext*> exprs;
    std::shared_ptr<FileSystem> fs; // Own credential-configured SR filesystem for every borrowed SDK use.
    std::shared_ptr<PaimonWriteFileTracker> files;
    std::shared_ptr<PaimonFileSystem> native_fs;
    FrozenSchema schema;
    std::shared_ptr<paimon::MemoryPool> native_pool;
    std::unique_ptr<WriteArrowPool> arrow_pool;
    std::shared_ptr<paimon::Executor> native_executor;
    std::unique_ptr<paimon::FileStoreWrite> writer;
    NativeSinkMemoryManager* memory = nullptr;
    std::shared_ptr<std::atomic<int64_t>> occupied = std::make_shared<std::atomic<int64_t>>(0);
    RuntimeProfile* profile = nullptr;
    RuntimeProfile::Counter* write_time = nullptr;
    RuntimeProfile::Counter* prepare_time = nullptr;
    RuntimeProfile::Counter* convert_time = nullptr;
    RuntimeProfile::Counter* writers_counter = nullptr;
    RuntimeProfile::Counter* batches_counter = nullptr;
    RuntimeProfile::Counter* native_threads_counter = nullptr;
    RuntimeProfile::Counter* files_counter = nullptr;
    RuntimeProfile::Counter* rows_counter = nullptr;
    RuntimeProfile::Counter* bytes_counter = nullptr;
    std::set<std::pair<std::map<std::string, std::string>, int32_t>> active_groups;
    int64_t max_writers = 0;
    int64_t max_memory = 0;
    int64_t row_count = 0;
    bool initialized = false;
    bool finishing = false;
    bool handed_off = false; // Only read after waiting for the single finish task.
    std::mutex mutex;
    std::condition_variable condition;
    bool pending = false;
    Status failure;
};

PaimonChunkSink::PaimonChunkSink(std::shared_ptr<PaimonChunkSinkContext> context, int32_t driver_id)
        : _impl(std::make_unique<Impl>(std::move(context), driver_id)) {}
PaimonChunkSink::~PaimonChunkSink() = default;

Status PaimonChunkSink::init(formats::AsyncFlushStreamPoller*, RuntimeProfile* profile, SinkMemoryManager* manager) {
    try {
        auto result = _impl->init(profile, manager);
        if (!result.ok()) _impl->set_status(result);
        return result;
    } catch (const std::exception&) {
        auto result = Status::InternalError("Paimon writer initialization failed");
        _impl->set_status(result);
        return result;
    }
}
Status PaimonChunkSink::add(const ChunkPtr& chunk) {
    try {
        auto result = _impl->add(chunk);
        if (!result.ok()) _impl->set_status(result);
        return result;
    } catch (const std::bad_alloc&) {
        auto result = Status::MemoryLimitExceeded("Paimon write allocation failed");
        _impl->set_status(result);
        return result;
    } catch (const std::exception&) {
        auto result = Status::InternalError("Paimon native write failed");
        _impl->set_status(result);
        return result;
    }
}
Status PaimonChunkSink::finish() {
    try {
        return _impl->finish();
    } catch (const std::bad_alloc&) {
        auto result = Status::MemoryLimitExceeded("Paimon finish scheduling allocation failed");
        _impl->set_status(result);
        return result;
    }
}
void PaimonChunkSink::rollback() {
    _impl->wait();
    try {
        _impl->cleanup();
    } catch (const std::exception&) {
        _impl->set_status(Status::IOError("Paimon unpublished writer cleanup failed"));
    }
}
bool PaimonChunkSink::is_finished() {
    return _impl->finished();
}
Status PaimonChunkSink::status() {
    return _impl->get_status();
}
SinkOperatorMemoryManager* PaimonChunkSink::op_mem_mgr() const {
    return _impl->memory;
}

} // namespace connector
} // namespace starrocks
