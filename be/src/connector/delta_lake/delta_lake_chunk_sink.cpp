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

#include "connector/delta_lake/delta_lake_chunk_sink.h"

#include <arrow/util/decimal.h>
#include <fmt/format.h>

#include <algorithm>
#include <cstring>

#include "base/string/utf8_check.h"
#include "column/chunk.h"
#include "column/column.h"
#include "connector/common/utils.h"
#include "formats/parquet/parquet_file_writer.h"
#include "formats/utils.h"
#include "fs/fs_factory.h"
#include "runtime/runtime_state.h"
#include "types/date_value.h"

namespace starrocks::connector {

namespace {

template <typename T>
std::optional<T> decode_little_endian(const std::string& value) {
    if (value.size() != sizeof(T)) {
        return std::nullopt;
    }
    T result;
    std::memcpy(&result, value.data(), sizeof(T));
    return result;
}

// Number of UTF-8 characters, or nullopt when the bytes are not valid UTF-8.
std::optional<size_t> utf8_length(const std::string& value) {
    if (!validate_utf8(value.data(), value.size())) {
        return std::nullopt;
    }
    size_t length = 0;
    for (char c : value) {
        if ((static_cast<unsigned char>(c) & 0xC0) != 0x80) {
            length++;
        }
    }
    return length;
}

// The first `chars` UTF-8 characters of a valid UTF-8 string.
std::string utf8_prefix(const std::string& value, size_t chars) {
    size_t seen = 0;
    for (size_t i = 0; i < value.size(); i++) {
        if ((static_cast<unsigned char>(value[i]) & 0xC0) != 0x80) {
            if (seen == chars) {
                return value.substr(0, i);
            }
            seen++;
        }
    }
    return value;
}

std::string decimal_text(const arrow::Decimal128& value, int scale) {
    return value.ToString(scale);
}

} // namespace

std::string DeltaLakeSinkUtils::escape_path_name(const std::string& name) {
    // The characters escaped by Hive FileUtils.escapePathName, which Delta Spark uses for partition paths.
    static const std::string kSpecial = "\"#%'*/:=?\\\x7F{[]^";
    std::string escaped;
    escaped.reserve(name.size());
    for (char c : name) {
        auto uc = static_cast<unsigned char>(c);
        if (uc < 0x20 || kSpecial.find(c) != std::string::npos) {
            escaped += fmt::format("%{:02X}", uc);
        } else {
            escaped += c;
        }
    }
    return escaped;
}

std::string DeltaLakeSinkUtils::partition_dir_value(const std::optional<std::string>& value) {
    if (!value.has_value()) {
        return NULL_PARTITION_DIR;
    }
    std::string escaped = escape_path_name(*value);
    // Keep a value spelled like the null directory apart from NULL. escape_path_name always escapes
    // '%', so "%5F" cannot come from any other value.
    if (escaped == NULL_PARTITION_DIR) {
        escaped = "%5F" + escaped.substr(1);
    }
    return escaped;
}

StatusOr<std::optional<std::string>> DeltaLakeSinkUtils::partition_value(const TypeDescriptor& type,
                                                                         const ColumnPtr& column, int idx) {
    DCHECK(idx >= 0 && idx < column->size());
    auto datum = column->get(idx);
    if (datum.is_null()) {
        return std::optional<std::string>();
    }
    std::string text;
    switch (type.type) {
    case TYPE_BOOLEAN:
        text = datum.get_uint8() ? "true" : "false";
        break;
    case TYPE_TINYINT:
        text = std::to_string(datum.get_int8());
        break;
    case TYPE_SMALLINT:
        text = std::to_string(datum.get_int16());
        break;
    case TYPE_INT:
        text = std::to_string(datum.get_int32());
        break;
    case TYPE_BIGINT:
        text = std::to_string(datum.get_int64());
        break;
    case TYPE_DATE:
        text = datum.get_date().to_string();
        break;
    case TYPE_DATETIME:
        text = datum.get_timestamp().to_string();
        break;
    case TYPE_CHAR:
    case TYPE_VARCHAR: {
        const Slice& slice = datum.get_slice();
        // The value reaches the Delta log as a JSON string; other bytes would be replaced on the way.
        if (!validate_utf8(slice.data, slice.size)) {
            return Status::InvalidArgument("value is not valid UTF-8");
        }
        text = slice.to_string();
        break;
    }
    case TYPE_DECIMAL32:
        text = decimal_text(arrow::Decimal128(datum.get_int32()), type.scale);
        break;
    case TYPE_DECIMAL64:
        text = decimal_text(arrow::Decimal128(datum.get_int64()), type.scale);
        break;
    case TYPE_DECIMAL128: {
        auto value = datum.get_int128();
        text = decimal_text(arrow::Decimal128(static_cast<int64_t>(value >> 64), static_cast<uint64_t>(value)),
                            type.scale);
        break;
    }
    default:
        return Status::NotSupported(
                fmt::format("Delta Lake partition column type {} is not supported", type.debug_string()));
    }
    if (text.empty()) {
        return std::optional<std::string>();
    }
    return std::optional<std::string>(std::move(text));
}

std::optional<std::string> DeltaLakeSinkUtils::stats_bound(const TypeDescriptor& type, const std::string& plain_value,
                                                           bool is_max) {
    switch (type.type) {
    case TYPE_TINYINT:
    case TYPE_SMALLINT:
    case TYPE_INT: {
        auto value = decode_little_endian<int32_t>(plain_value);
        return value.has_value() ? std::optional<std::string>(std::to_string(*value)) : std::nullopt;
    }
    case TYPE_BIGINT: {
        auto value = decode_little_endian<int64_t>(plain_value);
        return value.has_value() ? std::optional<std::string>(std::to_string(*value)) : std::nullopt;
    }
    case TYPE_DATE: {
        auto days = decode_little_endian<int32_t>(plain_value);
        if (!days.has_value()) {
            return std::nullopt;
        }
        return DateValue::from_days_since_unix_epoch(*days).to_string();
    }
    case TYPE_DECIMAL32: {
        auto value = decode_little_endian<int32_t>(plain_value);
        return value.has_value() ? std::optional<std::string>(decimal_text(arrow::Decimal128(*value), type.scale))
                                 : std::nullopt;
    }
    case TYPE_DECIMAL64: {
        auto value = decode_little_endian<int64_t>(plain_value);
        return value.has_value() ? std::optional<std::string>(decimal_text(arrow::Decimal128(*value), type.scale))
                                 : std::nullopt;
    }
    case TYPE_DECIMAL128: {
        // FIXED_LEN_BYTE_ARRAY holding the big-endian two's complement unscaled value.
        if (plain_value.empty() || plain_value.size() > 16) {
            return std::nullopt;
        }
        auto value = arrow::Decimal128::FromBigEndian(reinterpret_cast<const uint8_t*>(plain_value.data()),
                                                      static_cast<int32_t>(plain_value.size()));
        if (!value.ok()) {
            return std::nullopt;
        }
        return decimal_text(*value, type.scale);
    }
    case TYPE_CHAR:
    case TYPE_VARCHAR: {
        auto length = utf8_length(plain_value);
        if (!length.has_value()) {
            return std::nullopt;
        }
        if (*length <= MAX_STRING_STATS_LENGTH) {
            return plain_value;
        }
        // A prefix is still a lower bound, but no longer an upper bound.
        if (is_max) {
            return std::nullopt;
        }
        return utf8_prefix(plain_value, MAX_STRING_STATS_LENGTH);
    }
    default:
        // FLOAT and DOUBLE bounds are left out: NaN and signed zero make them unsafe for data skipping.
        // DATETIME bounds are left out: the Delta log keeps millisecond bounds and the time zone
        // semantics depend on the Delta column type, which the FE decides.
        return std::nullopt;
    }
}

DeltaLakeChunkSink::DeltaLakeChunkSink(std::vector<std::string> partition_columns,
                                       std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                                       std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory,
                                       RuntimeState* state, std::string root_path,
                                       std::map<std::string, TypeDescriptor> stats_column_types)
        : PartitionedConnectorChunkSink(std::move(partition_columns), std::move(partition_column_evaluators),
                                        std::move(partition_chunk_writer_factory), state, true),
          _root_path(PathUtils::remove_trailing_slash(root_path)),
          _stats_column_types(std::move(stats_column_types)) {}

Status DeltaLakeChunkSink::add(const ChunkPtr& chunk) {
    if (chunk->num_rows() == 0) {
        return Status::OK();
    }
    if (_partition_column_names.empty()) {
        return write_partition_chunk(DEFAULT_PARTITION, {}, chunk);
    }
    Columns columns;
    columns.reserve(_partition_column_evaluators.size());
    for (auto& evaluator : _partition_column_evaluators) {
        ASSIGN_OR_RETURN(auto column, evaluator->evaluate(chunk.get()));
        columns.push_back(std::move(column));
    }
    const std::vector<int8_t> no_null_flags(columns.size(), 0);
    ASSIGN_OR_RETURN(auto first_dir, resolve_partition(columns, 0));
    if (same_partition_as_first_row(columns, chunk->num_rows())) {
        return write_partition_chunk(first_dir, no_null_flags, chunk);
    }

    // The exchange in front of the sink keys rows by a text form that does not tell NULL from the
    // string 'null', so one chunk can hold rows of several partitions. Split it by partition.
    std::map<std::string, std::vector<uint32_t>> rows_by_dir;
    for (size_t row = 0; row < chunk->num_rows(); row++) {
        ASSIGN_OR_RETURN(auto dir, partition_dir_of(columns, row, nullptr));
        rows_by_dir[dir].push_back(static_cast<uint32_t>(row));
    }
    for (const auto& [dir, rows] : rows_by_dir) {
        // Record the partition values once per directory, not once per row.
        RETURN_IF_ERROR(resolve_partition(columns, rows.front()).status());
        ChunkPtr part = chunk->clone_empty(rows.size());
        part->append_selective(*chunk, rows.data(), 0, static_cast<uint32_t>(rows.size()));
        RETURN_IF_ERROR(write_partition_chunk(dir, no_null_flags, part));
    }
    return Status::OK();
}

bool DeltaLakeChunkSink::same_partition_as_first_row(const Columns& columns, size_t num_rows) {
    for (const auto& column : columns) {
        for (size_t row = 1; row < num_rows; row++) {
            // NullableColumn::compare_at tells NULL from every value, including the string 'null'.
            if (column->compare_at(row, 0, *column, 1) != 0) {
                return false;
            }
        }
    }
    return true;
}

StatusOr<std::string> DeltaLakeChunkSink::resolve_partition(const Columns& columns, size_t row) {
    std::vector<TDeltaLakePartitionValue> values;
    ASSIGN_OR_RETURN(auto partition_dir, partition_dir_of(columns, row, &values));
    std::lock_guard<std::mutex> lock(_partition_values_mutex);
    _partition_values.try_emplace(partition_dir, std::move(values));
    return partition_dir;
}

StatusOr<std::string> DeltaLakeChunkSink::partition_dir_of(const Columns& columns, size_t row,
                                                           std::vector<TDeltaLakePartitionValue>* values) const {
    DCHECK_EQ(columns.size(), _partition_column_names.size());
    std::string partition_dir;
    for (size_t i = 0; i < columns.size(); i++) {
        auto result = DeltaLakeSinkUtils::partition_value(_partition_column_evaluators[i]->type(), columns[i],
                                                          static_cast<int>(row));
        if (!result.ok()) {
            return Status::InvalidArgument(fmt::format("Delta Lake partition column {}: {}", _partition_column_names[i],
                                                       result.status().message()));
        }
        const std::optional<std::string>& text = result.value();
        if (values != nullptr) {
            TDeltaLakePartitionValue value;
            value.__set_name(_partition_column_names[i]);
            value.__set_is_null(!text.has_value());
            if (text.has_value()) {
                value.__set_value(*text);
            }
            values->push_back(std::move(value));
        }
        partition_dir += DeltaLakeSinkUtils::escape_path_name(_partition_column_names[i]);
        partition_dir += "=";
        partition_dir += DeltaLakeSinkUtils::partition_dir_value(text);
        partition_dir += "/";
    }
    return partition_dir;
}

StatusOr<TDeltaLakeDataFile> DeltaLakeChunkSink::make_data_file(const formats::FileCommitResult& file_result) {
    const std::string& location = file_result.location;
    const std::string prefix = _root_path + "/";
    if (location.compare(0, prefix.size(), prefix) != 0) {
        return Status::InternalError(
                fmt::format("Delta Lake data file {} is not under the table location {}", location, _root_path));
    }
    std::string relative_path = location.substr(prefix.size());

    TDeltaLakeDataFile data_file;
    data_file.__set_path(relative_path);
    data_file.__set_file_size_in_bytes(file_result.file_statistics.file_size);
    data_file.__set_record_count(file_result.file_statistics.record_count);

    if (!_partition_column_names.empty()) {
        auto slash = relative_path.rfind('/');
        std::string partition_dir = slash == std::string::npos ? "" : relative_path.substr(0, slash + 1);
        std::lock_guard<std::mutex> lock(_partition_values_mutex);
        auto it = _partition_values.find(partition_dir);
        if (it == _partition_values.end()) {
            return Status::InternalError(fmt::format("No partition values for Delta Lake data file {}", location));
        }
        data_file.__set_partition_values(it->second);
    }

    std::vector<TDeltaLakeColumnStats> column_stats;
    const auto& by_name = file_result.file_statistics.column_statistics_by_name;
    if (by_name.has_value()) {
        for (const auto& [name, type] : _stats_column_types) {
            auto it = by_name->find(name);
            if (it == by_name->end()) {
                continue;
            }
            TDeltaLakeColumnStats stats;
            stats.__set_name(name);
            if (it->second.null_count.has_value()) {
                stats.__set_null_count(*it->second.null_count);
            }
            if (it->second.min_value.has_value()) {
                if (auto bound = DeltaLakeSinkUtils::stats_bound(type, *it->second.min_value, false)) {
                    stats.__set_min_value(*bound);
                }
            }
            if (it->second.max_value.has_value()) {
                if (auto bound = DeltaLakeSinkUtils::stats_bound(type, *it->second.max_value, true)) {
                    stats.__set_max_value(*bound);
                }
            }
            column_stats.push_back(std::move(stats));
        }
    }
    data_file.__set_column_stats(std::move(column_stats));
    return data_file;
}

void DeltaLakeChunkSink::callback_on_commit(const CommitResult& result) {
    push_rollback_action(result.file_result.rollback_action);
    if (!result.file_result.io_status.ok()) {
        return;
    }
    auto data_file = make_data_file(result.file_result);
    if (!data_file.ok()) {
        set_status(data_file.status());
        return;
    }
    _state->update_num_rows_load_sink(result.file_result.file_statistics.record_count);
    TSinkCommitInfo commit_info;
    commit_info.__set_delta_lake_data_file(std::move(data_file).value());
    _state->add_sink_commit_info(commit_info);
    COUNTER_UPDATE(_sink_profile->write_file_counter, 1);
    COUNTER_UPDATE(_sink_profile->write_file_record_counter, result.file_result.file_statistics.record_count);
    COUNTER_UPDATE(_sink_profile->write_file_bytes, result.file_result.file_statistics.file_size);
}

DeltaLakeChunkSinkProvider::DeltaLakeChunkSinkProvider(std::shared_ptr<DeltaLakeChunkSinkContext> ctx)
        : _ctx(std::move(ctx)) {}

StatusOr<std::unique_ptr<ConnectorSink>> DeltaLakeChunkSinkProvider::create_sink(int32_t driver_id) {
    auto ctx = _ctx;
    auto* runtime_state = ctx->runtime_state;
    if (runtime_state == nullptr) {
        return Status::InternalError("DeltaLakeChunkSinkContext requires runtime_state");
    }
    ASSIGN_OR_RETURN(std::shared_ptr<FileSystem> fs,
                     FileSystemFactory::CreateUniqueFromString(ctx->path, FSOptions(&ctx->cloud_conf)));
    auto data_column_evaluators = ColumnEvaluator::clone(ctx->data_column_evaluators);
    // type() needs an initialized evaluator. The writer factory initializes them again, which does nothing.
    RETURN_IF_ERROR(ColumnEvaluator::init(data_column_evaluators));

    std::map<std::string, TypeDescriptor> stats_column_types;
    for (const auto& name : ctx->stats_column_names) {
        auto it = std::find(ctx->data_column_names.begin(), ctx->data_column_names.end(), name);
        if (it == ctx->data_column_names.end()) {
            return Status::InvalidArgument(fmt::format("Delta Lake statistics column {} is not a data column", name));
        }
        stats_column_types.emplace(name, data_column_evaluators[it - ctx->data_column_names.begin()]->type());
    }

    auto options = ctx->options;
    if (!stats_column_types.empty()) {
        options[formats::ParquetWriterOptions::COLLECT_COLUMN_STATISTICS_BY_NAME] = "true";
    }
    auto location_provider = std::make_shared<connector::LocationProvider>(
            PathUtils::remove_trailing_slash(ctx->path), print_id(runtime_state->query_id()),
            runtime_state->be_number(), driver_id, formats::PARQUET);
    auto file_writer_factory = std::make_shared<formats::ParquetFileWriterFactory>(
            fs, ctx->compression_type, options, ctx->data_column_names,
            std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(std::move(data_column_evaluators)),
            // No field ids, so DATETIME is written as a timestamp not adjusted to UTC (TIMESTAMP_NTZ); the FE refuses
            // tables with TIMESTAMP columns.
            std::nullopt, ctx->executor, runtime_state);

    auto partition_chunk_writer_ctx =
            std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
                    {file_writer_factory, location_provider, ctx->max_file_size, ctx->partition_column_names.empty()}});
    auto partition_chunk_writer_factory =
            std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);

    auto partition_column_evaluators = ColumnEvaluator::clone(ctx->partition_column_evaluators);
    return std::make_unique<connector::DeltaLakeChunkSink>(
            ctx->partition_column_names, std::move(partition_column_evaluators),
            std::move(partition_chunk_writer_factory), runtime_state, ctx->path, std::move(stats_column_types));
}

} // namespace starrocks::connector
