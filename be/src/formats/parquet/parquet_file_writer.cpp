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

#include "formats/parquet/parquet_file_writer.h"

#include <arrow/util/secure_string.h>
#include <fmt/core.h>
#include <glog/logging.h>
#include <openssl/crypto.h>
#include <openssl/rand.h>
#include <parquet/encryption/encryption.h>
#include <parquet/exception.h>
#include <parquet/file_writer.h>
#include <parquet/metadata.h>
#include <parquet/parquet_version.h>
#include <parquet/properties.h>
#include <parquet/statistics.h>
#include <runtime/current_thread.h>

#include <algorithm>
#include <charconv>
#include <future>
#include <limits>
#include <ostream>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

#include "base/failpoint/fail_point.h"
#include "column/column_helper.h"
#include "common/http/content_type.h"
#include "common/thread/priority_thread_pool.hpp"
#include "common/util/debug_util.h"
#include "formats/file_writer.h"
#include "formats/parquet/arrow_memory_pool.h"
#include "formats/parquet/chunk_writer.h"
#include "formats/parquet/file_writer.h"
#include "formats/parquet/utils.h"
#include "formats/utils.h"
#include "fs/fs.h"
#include "runtime/runtime_state.h"
#include "types/logical_type.h"

namespace starrocks {
class Chunk;
class ColumnHelper;
} // namespace starrocks

namespace starrocks::formats {

namespace {

constexpr auto kUnsupportedBooleanV2 =
        "Parquet DataPage V2 with BOOLEAN columns is not supported by the StarRocks reader (issue #78692)";

bool contains_boolean(const TypeDescriptor& type) {
    if (type.type == TYPE_BOOLEAN) {
        return true;
    }
    for (const auto& child : type.children) {
        if (contains_boolean(child)) {
            return true;
        }
    }
    return false;
}

StatusOr<TCompressionType::type> parse_parquet_codec_name(const std::string& name) {
    if (boost::iequals(name, "snappy")) {
        return TCompressionType::SNAPPY;
    }
    if (boost::iequals(name, "gzip")) {
        return TCompressionType::GZIP;
    }
    if (boost::iequals(name, "brotli")) {
        return TCompressionType::BROTLI;
    }
    if (boost::iequals(name, "zstd")) {
        return TCompressionType::ZSTD;
    }
    if (boost::iequals(name, "lz4")) {
        return TCompressionType::LZ4;
    }
    if (boost::iequals(name, "uncompressed") || boost::iequals(name, "none")) {
        return TCompressionType::NO_COMPRESSION;
    }
    if (boost::iequals(name, "zlib")) {
        return TCompressionType::ZLIB;
    }
    return Status::InvalidArgument(fmt::format("unsupported parquet compression codec: {}", name));
}

Status parse_column_compression_options(const std::map<std::string, std::string>& options,
                                        ParquetWriterOptions* parsed) {
    for (const auto& [key, value] : options) {
        if (key.rfind(ParquetWriterOptions::COLUMN_COMPRESSION_CODEC_PREFIX, 0) == 0) {
            std::string column = key.substr(ParquetWriterOptions::COLUMN_COMPRESSION_CODEC_PREFIX.size());
            if (column.empty()) {
                continue;
            }
            ASSIGN_OR_RETURN(auto codec, parse_parquet_codec_name(value));
            parsed->column_compression_codec[std::move(column)] = codec;
        } else if (key.rfind(ParquetWriterOptions::COLUMN_COMPRESSION_LEVEL_PREFIX, 0) == 0) {
            std::string column = key.substr(ParquetWriterOptions::COLUMN_COMPRESSION_LEVEL_PREFIX.size());
            if (column.empty()) {
                continue;
            }
            int level = 0;
            auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), level);
            if (error != std::errc{} || end != value.data() + value.size()) {
                return Status::InvalidArgument(
                        fmt::format("invalid parquet compression level for column {}: {}", column, value));
            }
            parsed->column_compression_level[std::move(column)] = level;
        }
    }
    return Status::OK();
}

StatusOr<::parquet::Encoding::type> parquet_value_encoding_from_name(const std::string& name) {
    if (boost::iequals(name, "PLAIN")) {
        return ::parquet::Encoding::PLAIN;
    }
    if (boost::iequals(name, "DELTA_BINARY_PACKED")) {
        return ::parquet::Encoding::DELTA_BINARY_PACKED;
    }
    if (boost::iequals(name, "DELTA_LENGTH_BYTE_ARRAY")) {
        return ::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY;
    }
    if (boost::iequals(name, "DELTA_BYTE_ARRAY")) {
        return ::parquet::Encoding::DELTA_BYTE_ARRAY;
    }
    if (boost::iequals(name, "BYTE_STREAM_SPLIT")) {
        return ::parquet::Encoding::BYTE_STREAM_SPLIT;
    }
    return Status::InvalidArgument(
            fmt::format("write.parquet.encoding.column must be PLAIN, DELTA_BINARY_PACKED, "
                        "DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, or BYTE_STREAM_SPLIT: {}",
                        name));
}

bool encoding_supported_for_type(::parquet::Encoding::type encoding, LogicalType type) {
    switch (encoding) {
    case ::parquet::Encoding::PLAIN:
        return true;
    case ::parquet::Encoding::DELTA_BINARY_PACKED:
        return type == TYPE_TINYINT || type == TYPE_SMALLINT || type == TYPE_INT || type == TYPE_BIGINT ||
               type == TYPE_DATE || type == TYPE_DATETIME || type == TYPE_TIME || type == TYPE_DECIMAL32 ||
               type == TYPE_DECIMAL64;
    case ::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY:
    case ::parquet::Encoding::DELTA_BYTE_ARRAY:
        return type == TYPE_CHAR || type == TYPE_VARCHAR || type == TYPE_BINARY || type == TYPE_VARBINARY;
    case ::parquet::Encoding::BYTE_STREAM_SPLIT:
        return type == TYPE_FLOAT || type == TYPE_DOUBLE;
    default:
        return false;
    }
}

StatusOr<LogicalType> parquet_path_leaf_type(const std::vector<std::string>& column_names,
                                             const std::vector<TypeDescriptor>& types, const std::string& path) {
    std::string_view rest = path;
    auto take = [&]() {
        auto dot = rest.find('.');
        std::string_view part = rest.substr(0, dot);
        rest = dot == std::string_view::npos ? std::string_view{} : rest.substr(dot + 1);
        return part;
    };
    std::string top(take());
    auto it = std::find(column_names.begin(), column_names.end(), top);
    if (it == column_names.end()) {
        return Status::InvalidArgument(fmt::format("unknown column: {}", path));
    }
    size_t idx = static_cast<size_t>(std::distance(column_names.begin(), it));
    if (idx >= types.size()) {
        return Status::InvalidArgument(fmt::format("unknown column: {}", path));
    }
    TypeDescriptor current = types[idx];
    while (!rest.empty()) {
        std::string_view part = take();
        if (current.type == TYPE_ARRAY) {
            if (part == "list") {
                continue;
            }
            if (current.children.empty()) {
                return Status::InvalidArgument(fmt::format("unknown column: {}", path));
            }
            current = current.children[0];
        } else if (current.type == TYPE_MAP) {
            if (part == "key_value") {
                continue;
            }
            if (part == "key" && !current.children.empty()) {
                current = current.children[0];
            } else if (part == "value" && current.children.size() > 1) {
                current = current.children[1];
            } else {
                return Status::InvalidArgument(fmt::format("unknown column: {}", path));
            }
        } else if (current.type == TYPE_STRUCT) {
            bool found = false;
            for (size_t i = 0; i < current.field_names.size() && i < current.children.size(); ++i) {
                if (current.field_names[i] == part) {
                    current = current.children[i];
                    found = true;
                    break;
                }
            }
            if (!found) {
                return Status::InvalidArgument(fmt::format("unknown column: {}", path));
            }
        } else {
            return Status::InvalidArgument(fmt::format("unknown column: {}", path));
        }
    }
    return current.type;
}

Status require_parquet_column_path(const std::vector<std::string>& column_names,
                                   const std::vector<TypeDescriptor>& types, const std::string& col_name,
                                   const char* prefix) {
    auto leaf = parquet_path_leaf_type(column_names, types, col_name);
    if (!leaf.ok()) {
        return Status::InvalidArgument(fmt::format("{}{} refers to unknown column: {}", prefix, col_name, col_name));
    }
    return Status::OK();
}

Status check_column_encodings(const std::vector<std::string>& column_names, const std::vector<TypeDescriptor>& types,
                              const std::unordered_map<std::string, std::string>& encodings,
                              const std::unordered_map<std::string, bool>& dictionary_enabled) {
    for (const auto& [col_name, _] : dictionary_enabled) {
        RETURN_IF_ERROR(require_parquet_column_path(column_names, types, col_name,
                                                    "write.parquet.dict-encoding-enabled.column."));
    }
    for (const auto& [col_name, encoding_name] : encodings) {
        RETURN_IF_ERROR(require_parquet_column_path(column_names, types, col_name, "write.parquet.encoding.column."));
        ASSIGN_OR_RETURN(auto encoding, parquet_value_encoding_from_name(encoding_name));
        ASSIGN_OR_RETURN(auto leaf_type, parquet_path_leaf_type(column_names, types, col_name));
        if (!encoding_supported_for_type(encoding, leaf_type)) {
            return Status::InvalidArgument(fmt::format("write.parquet.encoding.column.{}={} is not valid for type {}",
                                                       col_name, encoding_name, type_to_string(leaf_type)));
        }
    }
    return Status::OK();
}

// StarRocks' native Parquet reader cannot decode RLE-encoded BOOLEAN values
// currently emitted by V2 writers (see issue #78692).
Status check_data_page_version(::parquet::ParquetDataPageVersion version, const std::vector<TypeDescriptor>& types) {
    if (version != ::parquet::ParquetDataPageVersion::V2) {
        return Status::OK();
    }
    for (const auto& type : types) {
        if (contains_boolean(type)) {
            return Status::NotSupported(kUnsupportedBooleanV2);
        }
    }
    return Status::OK();
}

} // namespace

DEFINE_FAIL_POINT(parquet_writer_close_failed);
DEFINE_FAIL_POINT(parquet_writer_throw_exception);
DEFINE_FAIL_POINT(parquet_writer_rowgroup_write_failed);

namespace {
// Map the Iceberg/Parquet cipher wire name to the parquet-cpp enum. FE sends the normalized Parquet
// name ("AES_GCM_V1" / "AES_GCM_CTR_V1"); an unrecognised name is rejected rather than silently
// defaulted, because a wrong cipher would be undetectable on disk.
//
// An ABSENT name maps to AES_GCM_V1 deliberately, and it is not the same case: that is what an FE
// which sends only a length looks like, and GCM is both parquet-java's default under Iceberg and the
// only PME mode that authenticates page data -- so it is the safe reading of "unspecified", not a
// guess between two options.
StatusOr<::parquet::ParquetCipher::type> parquet_cipher_from_name(const std::string& name) {
    if (name == "AES_GCM_V1" || name.empty()) {
        return ::parquet::ParquetCipher::AES_GCM_V1;
    }
    if (name == "AES_GCM_CTR_V1") {
        return ::parquet::ParquetCipher::AES_GCM_CTR_V1;
    }
    return Status::NotSupported(fmt::format("unsupported parquet encryption algorithm: {}", name));
}
} // namespace

Status ParquetFileWriter::write(Chunk* chunk) {
    if (_rowgroup_writer == nullptr) {
        _rowgroup_writer = std::make_unique<parquet::ChunkWriter>(
                _writer->AppendBufferedRowGroup(), _type_descs, _schema, _eval_func, _writer_options->time_zone,
                _writer_options->use_legacy_decimal_encoding, _writer_options->use_int96_timestamp_encoding);
    }

    RETURN_IF_ERROR(_rowgroup_writer->write(chunk));

    FAIL_POINT_TRIGGER_EXECUTE(parquet_writer_rowgroup_write_failed, { _writer_options->rowgroup_size = 0; });
    if (_rowgroup_writer->estimated_buffered_bytes() >= _writer_options->rowgroup_size) {
        return _flush_row_group();
    }

    return Status::OK();
}

FileCommitResult ParquetFileWriter::close() {
    FileCommitResult result{
            .io_status = Status::OK(), .format = PARQUET, .location = _location, .rollback_action = _rollback_action};
    try {
        if (_writer != nullptr) {
            _writer->Close();
        }
        FAIL_POINT_TRIGGER_EXECUTE(parquet_writer_throw_exception, {
            throw ::parquet::ParquetException("Parquet writer throws exception by fail point");
        });
    } catch (const std::exception& e) {
        result.io_status.update(Status::IOError(fmt::format("{}: {}", "close file error", e.what())));
    }

    FAIL_POINT_TRIGGER_EXECUTE(parquet_writer_close_failed,
                               { result.io_status.update(Status::IOError("writer close failed by fail point")); });

    if (auto status = _output_stream->Close(); !status.ok()) {
        result.io_status.update(Status::IOError(fmt::format("{}: {}", "close output stream error", status.message())));
    }

    if (result.io_status.ok()) {
        result.file_statistics = _statistics(_writer->metadata().get(), _writer_options->column_ids.has_value(),
                                             _writer_options->collect_column_statistics_by_name);
        result.file_statistics.file_size = _output_stream->Tell().MoveValueUnsafe();
        // Hand the per-file encryption material to the sink so FE can build the
        // Iceberg key_metadata. Only set when the file was written encrypted.
        if (!_file_dek.empty()) {
            result.encryption_dek = _file_dek;
            result.encryption_aad_prefix = _aad_prefix;
        }
    }

    _writer = nullptr;
    return result;
}

int64_t ParquetFileWriter::get_written_bytes() {
    int64_t n = _output_stream->Tell().MoveValueUnsafe();
    if (_rowgroup_writer != nullptr) {
        n += _rowgroup_writer->estimated_buffered_bytes();
    }
    return n;
}

int64_t ParquetFileWriter::get_allocated_bytes() {
    return _memory_pool->bytes_allocated();
}

int64_t ParquetFileWriter::get_flush_batch_size() {
    return _writer_options->rowgroup_size;
}

Status ParquetFileWriter::_flush_row_group() {
    DCHECK(_rowgroup_writer != nullptr);
    try {
        _rowgroup_writer->close();
        FAIL_POINT_TRIGGER_EXECUTE(parquet_writer_rowgroup_write_failed, {
            throw ::parquet::ParquetException("Parquet row group writer throws exception by fail point");
        });
    } catch (const std::exception& e) {
        Status exception = Status::IOError(fmt::format("{}: {}", "flush rowgroup error", e.what()));
        LOG(WARNING) << exception;
        return exception;
    }

    _rowgroup_writer = nullptr;
    return Status::OK();
}

#define MERGE_STATS_CASE(ParquetType)                                                                              \
    case ParquetType: {                                                                                            \
        auto typed_left_stat =                                                                                     \
                std::static_pointer_cast<::parquet::TypedStatistics<::parquet::PhysicalType<ParquetType>>>(left);  \
        auto typed_right_stat =                                                                                    \
                std::static_pointer_cast<::parquet::TypedStatistics<::parquet::PhysicalType<ParquetType>>>(right); \
        typed_left_stat->Merge(*typed_right_stat);                                                                 \
        return;                                                                                                    \
    }

void merge_stats(const std::shared_ptr<::parquet::Statistics>& left,
                 const std::shared_ptr<::parquet::Statistics>& right) {
    DCHECK(left->physical_type() == right->physical_type());
    switch (left->physical_type()) {
        MERGE_STATS_CASE(::parquet::Type::BOOLEAN);
        MERGE_STATS_CASE(::parquet::Type::INT32);
        MERGE_STATS_CASE(::parquet::Type::INT64);
        MERGE_STATS_CASE(::parquet::Type::INT96);
        MERGE_STATS_CASE(::parquet::Type::FLOAT);
        MERGE_STATS_CASE(::parquet::Type::DOUBLE);
        MERGE_STATS_CASE(::parquet::Type::BYTE_ARRAY);
        MERGE_STATS_CASE(::parquet::Type::FIXED_LEN_BYTE_ARRAY);
    default: {
    }
    }
}

FileColumnStatistics ParquetFileWriter::_column_statistics(const ::parquet::FileMetaData* meta_data, int col_idx) {
    const auto* descr = meta_data->schema()->Column(col_idx);
    FileColumnStatistics column_stat;
    int64_t value_count = 0;
    int64_t null_count = 0;
    bool counts_valid = true;
    // Arrow has no INT96 statistics to merge into.
    bool bounds_valid = descr->physical_type() != ::parquet::Type::INT96;
    // Merged into a fresh object: the statistics in the file metadata stay unchanged.
    std::shared_ptr<::parquet::Statistics> merged;
    for (int rg_idx = 0; rg_idx < meta_data->num_row_groups(); rg_idx++) {
        auto chunk = meta_data->RowGroup(rg_idx)->ColumnChunk(col_idx);
        column_stat.column_size += chunk->total_compressed_size();
        auto stat = chunk->is_stats_set() ? chunk->statistics() : nullptr;
        if (stat == nullptr || !stat->HasNullCount()) {
            counts_valid = false;
            bounds_valid = false;
            continue;
        }
        value_count += stat->num_values() + stat->null_count();
        null_count += stat->null_count();
        if (!stat->HasMinMax()) {
            // A row group with values but no bounds (e.g. a value over the size limit) voids the merged bounds.
            bounds_valid &= stat->num_values() == 0;
        } else if (bounds_valid) {
            if (merged == nullptr) {
                merged = ::parquet::Statistics::Make(descr);
            }
            merge_stats(merged, stat);
        }
    }
    if (counts_valid) {
        column_stat.value_count = value_count;
        column_stat.null_count = null_count;
    }
    if (bounds_valid && merged != nullptr) {
        column_stat.min_value = merged->EncodeMin();
        column_stat.max_value = merged->EncodeMax();
    }
    return column_stat;
}

FileStatistics ParquetFileWriter::_statistics(const ::parquet::FileMetaData* meta_data, bool has_field_id,
                                              bool by_name) {
    DCHECK(meta_data != nullptr);
    FileStatistics file_statistics;
    file_statistics.record_count = meta_data->num_rows();
    if (!has_field_id && !by_name) {
        return file_statistics;
    }
    if (has_field_id) {
        file_statistics.split_offsets = parquet::ParquetUtils::collect_split_offsets(*meta_data);
        file_statistics.column_statistics_by_id.emplace();
    }
    if (by_name) {
        file_statistics.column_statistics_by_name.emplace();
    }
    // A column "a.b" and the field b of a struct a share a path. Neither is reported by name.
    std::set<std::string> seen;
    std::set<std::string> ambiguous;
    for (int col_idx = 0; col_idx < meta_data->num_columns(); col_idx++) {
        const auto* descr = meta_data->schema()->Column(col_idx);
        auto column_stat = _column_statistics(meta_data, col_idx);
        if (has_field_id) {
            file_statistics.column_statistics_by_id->emplace(descr->schema_node()->field_id(), column_stat);
        }
        if (by_name) {
            std::string path = descr->path()->ToDotString();
            if (!seen.insert(path).second) {
                ambiguous.insert(std::move(path));
            } else if (column_stat.null_count.has_value()) {
                file_statistics.column_statistics_by_name->emplace(std::move(path), std::move(column_stat));
            }
        }
    }
    for (const auto& path : ambiguous) {
        file_statistics.column_statistics_by_name->erase(path);
    }
    return file_statistics;
}

ParquetFileWriter::ParquetFileWriter(std::string location, std::shared_ptr<arrow::io::OutputStream> output_stream,
                                     std::vector<std::string> column_names, std::vector<TypeDescriptor> type_descs,
                                     std::vector<std::unique_ptr<ColumnEvaluator>>&& column_evaluators,
                                     TCompressionType::type compression_type,
                                     std::shared_ptr<ParquetWriterOptions> writer_options,
                                     std::function<void()> rollback_action, std::vector<bool> nullable)
        : _location(std::move(location)),
          _output_stream(std::move(output_stream)),
          _column_names(std::move(column_names)),
          _type_descs(std::move(type_descs)),
          _column_evaluators(std::move(column_evaluators)),
          _compression_type(compression_type),
          _writer_options(std::move(writer_options)),
          _nullable(std::move(nullable)),
          _rollback_action(std::move(rollback_action)) {
    if (auto* async_out = dynamic_cast<parquet::AsyncParquetOutputStream*>(_output_stream.get())) {
        async_out->set_memory_pool(_memory_pool);
    }
}

arrow::Result<std::shared_ptr<::parquet::schema::GroupNode>> ParquetFileWriter::_make_schema(
        const std::vector<std::string>& column_names, const std::vector<TypeDescriptor>& type_descs,
        const std::vector<FileColumnId>& file_column_ids, const std::vector<bool>& nullable) {
    ::parquet::schema::NodeVector fields;
    parquet::ParquetSchemaOptions schema_options{
            .use_legacy_decimal_encoding = _writer_options->use_legacy_decimal_encoding,
            .use_int96_timestamp_encoding = _writer_options->use_int96_timestamp_encoding,
    };
    for (int i = 0; i < type_descs.size(); i++) {
        ::parquet::Repetition::type repetition =
                (nullable.empty() || nullable[i]) ? ::parquet::Repetition::OPTIONAL : ::parquet::Repetition::REQUIRED;
        ARROW_ASSIGN_OR_RAISE(auto node,
                              parquet::ParquetBuildHelper::make_schema_node(column_names[i], type_descs[i], repetition,
                                                                            file_column_ids[i], schema_options))
        DCHECK(node != nullptr);
        fields.push_back(std::move(node));
    }
    return std::static_pointer_cast<::parquet::schema::GroupNode>(
            ::parquet::schema::GroupNode::Make("table", ::parquet::Repetition::REQUIRED, fields));
}

Status ParquetFileWriter::init() {
    for (auto& e : _column_evaluators) {
        RETURN_IF_ERROR(e->init());
    }
    _eval_func = [&](Chunk* chunk, size_t col_idx) { return _column_evaluators[col_idx]->evaluate(chunk); };

    auto status = [&]() {
        if (_writer_options->column_ids.has_value()) {
            ARROW_ASSIGN_OR_RAISE(
                    _schema, _make_schema(_column_names, _type_descs, _writer_options->column_ids.value(), _nullable));
        } else {
            std::vector<FileColumnId> column_ids(_type_descs.size());
            ARROW_ASSIGN_OR_RAISE(_schema, _make_schema(_column_names, _type_descs, column_ids, _nullable));
        }
        return arrow::Status::OK();
    }();

    if (!status.ok()) {
        return Status::NotSupported(status.message());
    }

    RETURN_IF_ERROR(check_data_page_version(_writer_options->data_page_version, _type_descs));
    RETURN_IF_ERROR(check_column_encodings(_column_names, _type_descs, _writer_options->column_encoding,
                                           _writer_options->column_dictionary_enabled));

    ASSIGN_OR_RETURN(auto compression, parquet::ParquetBuildHelper::convert_compression_type(_compression_type));

    // Build Parquet Modular Encryption properties if this is an encrypted Iceberg
    // table. BE generates a fresh per-file DEK (footer key) here; FE supplies only
    // the algorithm; the DEK and the AAD prefix are both generated here and returned to FE at
    // commit so FE can record them in the Iceberg key_metadata.
    std::shared_ptr<::parquet::FileEncryptionProperties> encryption_properties;
    if (_writer_options->encryption_enabled) {
        const int dek_len = _writer_options->encryption_dek_length;
        if (dek_len == 0) {
            return Status::InvalidArgument(
                    "encryption is enabled but no DEK length was supplied; refusing to pick one, as that "
                    "could write a key weaker than the table's encryption.data-key-length policy");
        }
        if (dek_len != 16 && dek_len != 24 && dek_len != 32) {
            return Status::InvalidArgument(fmt::format("invalid DEK length for encryption: {}", dek_len));
        }
        ASSIGN_OR_RETURN(auto cipher, parquet_cipher_from_name(_writer_options->encryption_algorithm));

        _file_dek.resize(dek_len);
        if (RAND_bytes(reinterpret_cast<unsigned char*>(_file_dek.data()), dek_len) != 1) {
            wipe_key_material();
            return Status::InternalError("failed to generate Parquet encryption key");
        }
        // 16-byte AAD prefix. Applied to the file's AAD below and recorded in key_metadata by FE;
        // the two must agree or no conforming reader can decrypt the file.
        _aad_prefix.resize(16);
        if (RAND_bytes(reinterpret_cast<unsigned char*>(_aad_prefix.data()), 16) != 1) {
            wipe_key_material();
            return Status::InternalError("failed to generate Parquet encryption AAD prefix");
        }

        try {
            // arrow 24 takes the footer key as a SecureString, which wipes its own buffer on
            // destruction. Copy _file_dek rather than moving it: it is still needed after this
            // block, to be returned to FE at commit for the Iceberg key_metadata.
            encryption_properties =
                    ::parquet::FileEncryptionProperties::Builder(::arrow::util::SecureString(std::string(_file_dek)))
                            .algorithm(cipher)
                            ->aad_prefix(_aad_prefix)
                            // Withhold the prefix from the file so a reader must supply it from the
                            // Iceberg key_metadata. That is what binds a file to its identity in the
                            // table: with the prefix stored in the file, substituting one file's bytes
                            // for another's carries the prefix along and verifies fine. Iceberg's own
                            // writer does the same.
                            ->disable_aad_prefix_storage()
                            ->build();
        } catch (const ::parquet::ParquetException& e) {
            wipe_key_material();
            return Status::InternalError(fmt::format("failed to build parquet encryption properties: {}", e.what()));
        }
    }

    ::parquet::WriterProperties::Builder builder;
    builder.version(_writer_options->version)
            ->data_page_version(_writer_options->data_page_version)
            ->enable_write_page_index()
            ->data_pagesize(_writer_options->page_size)
            ->write_batch_size(_writer_options->write_batch_size)
            ->dictionary_pagesize_limit(_writer_options->dictionary_pagesize)
            ->compression(compression)
            ->created_by(fmt::format("{} starrocks-{}", CREATED_BY_VERSION, get_short_version()))
            ->memory_pool(_memory_pool.get());
    if (_writer_options->compression_level.has_value()) {
        builder.compression_level(*_writer_options->compression_level);
    }
    if (_writer_options->max_rows_per_page.has_value()) {
        builder.max_rows_per_page(*_writer_options->max_rows_per_page);
    }

    for (const auto& [col_name, codec_type] : _writer_options->column_compression_codec) {
        ASSIGN_OR_RETURN(auto col_codec, parquet::ParquetBuildHelper::convert_compression_type(codec_type));
        builder.compression(col_name, col_codec);
        if (!_writer_options->column_compression_level.contains(col_name)) {
            // Arrow copies the table-wide level onto a newly configured column path.
            // Iceberg's fallback uses the overriding codec's default unless the codecs match.
            builder.compression_level(col_name, std::numeric_limits<int>::min());
        }
    }
    for (const auto& [col_name, level] : _writer_options->column_compression_level) {
        builder.compression_level(col_name, level);
    }

    // A chosen encoding applies only when the dictionary is off, so encoding wins.
    for (const auto& [col_name, _] : _writer_options->column_encoding) {
        builder.disable_dictionary(col_name);
    }
    // Apply column-level dictionary encoding configuration
    for (const auto& [col_name, enabled] : _writer_options->column_dictionary_enabled) {
        if (_writer_options->column_encoding.contains(col_name)) {
            continue;
        }
        if (enabled) {
            builder.enable_dictionary(col_name);
        } else {
            builder.disable_dictionary(col_name);
        }
    }
    for (const auto& [col_name, encoding_name] : _writer_options->column_encoding) {
        ASSIGN_OR_RETURN(auto encoding, parquet_value_encoding_from_name(encoding_name));
        builder.encoding(col_name, encoding);
    }

    // Parquet Modular Encryption is configured on the writer properties, not passed to
    // ParquetFileWriter::Open.
    if (encryption_properties != nullptr) {
        builder.encryption(encryption_properties);
    }
    _properties = builder.build();

    _writer = ::parquet::ParquetFileWriter::Open(_output_stream, _schema, _properties);
    return Status::OK();
}

ParquetFileWriter::~ParquetFileWriter() {
    wipe_key_material();
}

// std::string::clear() leaves the bytes in the buffer, so every path that drops the key -- the error
// paths in init() as well as destruction -- zeroes it first. This covers the writer's own copy only: the
// copies handed to FileCommitResult and on to FE in thrift are needed to commit the key and are not
// wiped here.
void ParquetFileWriter::wipe_key_material() {
    if (!_file_dek.empty()) {
        OPENSSL_cleanse(_file_dek.data(), _file_dek.size());
        _file_dek.clear();
    }
    if (!_aad_prefix.empty()) {
        OPENSSL_cleanse(_aad_prefix.data(), _aad_prefix.size());
        _aad_prefix.clear();
    }
}

ParquetFileWriterFactory::ParquetFileWriterFactory(
        std::shared_ptr<FileSystem> fs, TCompressionType::type compression_type,
        std::map<std::string, std::string> options, std::vector<std::string> column_names,
        std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> column_evaluators,
        std::optional<std::vector<formats::FileColumnId>> field_ids, PriorityThreadPool* executors,
        RuntimeState* runtime_state, std::vector<bool> nullable)
        : _fs(std::move(fs)),
          _compression_type(compression_type),
          _field_ids(std::move(field_ids)),
          _options(std::move(options)),
          _column_names(std::move(column_names)),
          _column_evaluators(std::move(column_evaluators)),
          _executors(executors),
          _runtime_state(runtime_state),
          _nullable(std::move(nullable)) {}

Status ParquetFileWriterFactory::init() {
    RETURN_IF_ERROR(ColumnEvaluator::init(*_column_evaluators));
    _parsed_options = std::make_shared<ParquetWriterOptions>();
    _parsed_options->column_ids = _field_ids;
    auto apply_size = [this](const std::string& key, int64_t* target) -> Status {
        auto it = _options.find(key);
        if (it == _options.end()) {
            return Status::OK();
        }
        int value = 0;
        const auto& bytes = it->second;
        auto [end, error] = std::from_chars(bytes.data(), bytes.data() + bytes.size(), value);
        if (error != std::errc{} || end != bytes.data() + bytes.size() || value <= 0) {
            return Status::InvalidArgument(fmt::format("{} must be a positive 32-bit byte count: {}", key, bytes));
        }
        *target = value;
        return Status::OK();
    };
    RETURN_IF_ERROR(apply_size(ParquetWriterOptions::PAGE_SIZE_BYTES, &_parsed_options->page_size));
    RETURN_IF_ERROR(apply_size(ParquetWriterOptions::DICT_SIZE_BYTES, &_parsed_options->dictionary_pagesize));
    RETURN_IF_ERROR(apply_size(ParquetWriterOptions::ROW_GROUP_SIZE_BYTES, &_parsed_options->rowgroup_size));
    if (auto it = _options.find(ParquetWriterOptions::COMPRESSION_LEVEL); it != _options.end()) {
        int level = 0;
        const auto& value = it->second;
        auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), level);
        if (error != std::errc{} || end != value.data() + value.size()) {
            return Status::InvalidArgument(fmt::format("invalid parquet compression level: {}", value));
        }
        _parsed_options->compression_level = level;
    }
    RETURN_IF_ERROR(parse_column_compression_options(_options, _parsed_options.get()));
    if (auto it = _options.find(ParquetWriterOptions::DATA_PAGE_VERSION); it != _options.end()) {
        if (boost::iequals(it->second, "v1")) {
            _parsed_options->data_page_version = ::parquet::ParquetDataPageVersion::V1;
        } else if (boost::iequals(it->second, "v2")) {
            _parsed_options->data_page_version = ::parquet::ParquetDataPageVersion::V2;
        } else {
            return Status::InvalidArgument(fmt::format("write.parquet.page-version must be v1 or v2: {}", it->second));
        }
    }
    if (auto it = _options.find(ParquetWriterOptions::PAGE_ROW_LIMIT); it != _options.end()) {
        int value = 0;
        const auto& rows = it->second;
        auto [end, error] = std::from_chars(rows.data(), rows.data() + rows.size(), value);
        if (error != std::errc{} || end != rows.data() + rows.size() || value <= 0) {
            return Status::InvalidArgument(
                    fmt::format("write.parquet.page-row-limit must be a positive 32-bit row count: {}", rows));
        }
        _parsed_options->max_rows_per_page = value;
    }
    if (_options.contains(ParquetWriterOptions::USE_LEGACY_DECIMAL_ENCODING)) {
        _parsed_options->use_legacy_decimal_encoding =
                boost::iequals(_options[ParquetWriterOptions::USE_LEGACY_DECIMAL_ENCODING], "true");
    }
    if (_options.contains(ParquetWriterOptions::USE_INT96_TIMESTAMP_ENCODING)) {
        _parsed_options->use_int96_timestamp_encoding =
                boost::iequals(_options[ParquetWriterOptions::USE_INT96_TIMESTAMP_ENCODING], "true");
    }
    if (_options.contains(ParquetWriterOptions::COLLECT_COLUMN_STATISTICS_BY_NAME)) {
        _parsed_options->collect_column_statistics_by_name =
                boost::iequals(_options[ParquetWriterOptions::COLLECT_COLUMN_STATISTICS_BY_NAME], "true");
    }
    if (_options.contains(ParquetWriterOptions::VERSION)) {
        const std::string& version = _options[ParquetWriterOptions::VERSION];
        if (boost::iequals(version, "1.0")) {
            _parsed_options->version = ::parquet::ParquetVersion::PARQUET_1_0;
        } else if (boost::iequals(version, "2.4")) {
            _parsed_options->version = ::parquet::ParquetVersion::PARQUET_2_4;
        } else if (boost::iequals(version, "2.6")) {
            _parsed_options->version = ::parquet::ParquetVersion::PARQUET_2_6;
        } else {
            return Status::NotSupported(fmt::format("parquet version {} is not supported", version));
        }
    }
#ifndef BE_TEST
    _parsed_options->time_zone = _runtime_state->timezone();
#endif
    // Apply column-level dictionary and value encoding configuration set via setters
    _parsed_options->column_dictionary_enabled = std::move(_column_dictionary_enabled);
    _parsed_options->column_encoding = std::move(_column_encoding);
    if (_options.contains("encryption_enabled") && boost::iequals(_options.at("encryption_enabled"), "true")) {
        _parsed_options->encryption_enabled = true;
        if (_options.contains("encryption_algorithm")) {
            _parsed_options->encryption_algorithm = _options.at("encryption_algorithm");
        }
        if (_options.contains("encryption_dek_length")) {
            _parsed_options->encryption_dek_length = std::stoi(_options.at("encryption_dek_length"));
        }
    }
    return Status::OK();
}

StatusOr<WriterAndStream> ParquetFileWriterFactory::create(const std::string& path) const {
    auto types = ColumnEvaluator::types(*_column_evaluators);
    // Reject an unsupported schema before the file exists: a writer that fails init() is never committed, so
    // its rollback action would not run and the empty file would be left behind.
    RETURN_IF_ERROR(check_data_page_version(_parsed_options->data_page_version, types));
    RETURN_IF_ERROR(check_column_encodings(_column_names, types, _parsed_options->column_encoding,
                                           _parsed_options->column_dictionary_enabled));
    auto mode = overwrite_existing() ? FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE : FileSystem::MUST_CREATE;
    ASSIGN_OR_RETURN(auto file, _fs->new_writable_file(WritableFileOptions{.direct_write = true,
                                                                           .mode = mode,
                                                                           .content_type = http::ContentType::PARQUET},
                                                       path));
    VLOG(3) << "create parquet file, path=" << path;
    auto rollback_action = [fs = _fs, path = path]() {
        WARN_IF_ERROR(ignore_not_found(fs->delete_file(path)), "fail to delete file");
    };
    auto column_evaluators = ColumnEvaluator::clone(*_column_evaluators);
    auto async_output_stream =
            std::make_unique<formats::AsyncFlushOutputStream>(std::move(file), _executors, _runtime_state);
    auto parquet_output_stream = std::make_shared<parquet::AsyncParquetOutputStream>(async_output_stream.get());
    auto writer = std::make_unique<ParquetFileWriter>(path, parquet_output_stream, _column_names, types,
                                                      std::move(column_evaluators), _compression_type, _parsed_options,
                                                      rollback_action, _nullable);
    return WriterAndStream{
            .stream = std::move(async_output_stream),
            .writer = std::move(writer),
    };
}

} // namespace starrocks::formats
