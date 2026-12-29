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

#include <arrow/api.h>
#include <arrow/buffer.h>
#include <arrow/io/api.h>
#include <arrow/io/file.h>
#include <arrow/io/interfaces.h>
#include <arrow/result.h>
#include <gen_cpp/DataSinks_types.h>
#include <parquet/api/reader.h>
#include <parquet/api/writer.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/exception.h>
#include <parquet/platform.h>
#include <parquet/properties.h>
#include <parquet/schema.h>
#include <parquet/types.h>
#include <stddef.h>
#include <stdint.h>

#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow_memory_pool.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "common/statusor.h"
#include "common/thread/priority_thread_pool.hpp"
#include "exprs/function_context.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"
#include "formats/parquet/arrow_memory_pool.h"
#include "formats/parquet/chunk_writer.h"
#include "formats/parquet/file_writer.h"
#include "formats/utils.h"
#include "fs/fs_fwd.h"
#include "gen_cpp/Types_types.h"
#include "runtime/runtime_fwd.h"
#include "types/type_descriptor.h"

namespace parquet {
class FileMetaData;
class ParquetFileWriter;
class WriterProperties;
} // namespace parquet
namespace starrocks {
class Chunk;
class FileSystem;
class PriorityThreadPool;

namespace parquet {
class ChunkWriter;
class ParquetOutputStream;
} // namespace parquet
} // namespace starrocks

namespace starrocks::formats {

using FileColumnId = ::starrocks::parquet::FileColumnId;

struct ParquetWriterOptions : FileWriterOptions {
    int64_t dictionary_pagesize = 1024 * 1024; // 1MB
    int64_t page_size = 1024 * 1024;           // 1MB
    int64_t write_batch_size = 4096;
    int64_t rowgroup_size = 128L * 1024 * 1024; // 128MB
    std::optional<int> compression_level;
    // Per-column codec/level overrides. Columns absent from these maps use the table-wide values.
    std::unordered_map<std::string, TCompressionType::type> column_compression_codec;
    std::unordered_map<std::string, int> column_compression_level;
    std::optional<std::vector<FileColumnId>> column_ids = std::nullopt;
    std::string time_zone = TimezoneUtils::default_time_zone;
    bool use_legacy_decimal_encoding = false;
    bool use_int96_timestamp_encoding = false;
    // Fill FileStatistics::column_statistics_by_name, for formats without field ids.
    bool collect_column_statistics_by_name = false;
    ::parquet::ParquetVersion::type version = ::parquet::ParquetVersion::PARQUET_2_6;
    ::parquet::ParquetDataPageVersion data_page_version = ::parquet::ParquetDataPageVersion::V1;
    std::optional<int64_t> max_rows_per_page;

    // Column-level dictionary encoding configuration
    // key: column name, value: whether to enable dictionary encoding
    // Columns not in this map use the global default behavior
    std::unordered_map<std::string, bool> column_dictionary_enabled;
    // Column-level non-dictionary value encoding. Arrow applies this only when the
    // column dictionary is disabled; a set encoding therefore also disables the dictionary.
    std::unordered_map<std::string, std::string> column_encoding;
    // Parquet Modular Encryption (PME) - for Iceberg encrypted tables.
    // BE generates a fresh per-file DEK; FE only signals that encryption is on and
    // which algorithm to use (Iceberg "encryption v0": footer key + algorithm only).
    bool encryption_enabled = false;
    std::string encryption_algorithm; // "AES_GCM_V1" or "AES_GCM_CTR_V1"
    // Bytes: 16, 24 or 32, from the Iceberg table property encryption.data-key-length. 0 means
    // "not supplied" and is REJECTED when encryption is on -- deliberately not defaulted. Silently
    // picking a length would write a key weaker than the table's declared policy with nothing
    // surfaced, so an absent length has to fail the write instead.
    int encryption_dek_length = 0;

    inline static std::string USE_LEGACY_DECIMAL_ENCODING = "use_legacy_decimal_encoding";
    inline static std::string USE_INT96_TIMESTAMP_ENCODING = "use_int96_timestamp_encoding";
    inline static std::string COLLECT_COLUMN_STATISTICS_BY_NAME = "collect_column_statistics_by_name";
    inline static std::string VERSION = "version";
    inline static std::string PAGE_SIZE_BYTES = "write.parquet.page-size-bytes";
    inline static std::string DICT_SIZE_BYTES = "write.parquet.dict-size-bytes";
    inline static std::string ROW_GROUP_SIZE_BYTES = "write.parquet.row-group-size-bytes";
    inline static std::string COMPRESSION_LEVEL = "write.parquet.compression-level";
    inline static std::string DATA_PAGE_VERSION = "write.parquet.page-version";
    inline static std::string PAGE_ROW_LIMIT = "write.parquet.page-row-limit";
    inline static std::string COLUMN_COMPRESSION_CODEC_PREFIX = "write.parquet.compression-codec.column.";
    inline static std::string COLUMN_COMPRESSION_LEVEL_PREFIX = "write.parquet.compression-level.column.";
};

class ParquetFileWriter final : public FileWriter {
public:
    ParquetFileWriter(std::string location, std::shared_ptr<arrow::io::OutputStream> output_stream,
                      std::vector<std::string> column_names, std::vector<TypeDescriptor> type_descs,
                      std::vector<std::unique_ptr<ColumnEvaluator>>&& column_evaluators,
                      TCompressionType::type compression_type, std::shared_ptr<ParquetWriterOptions> writer_options,
                      std::function<void()> rollback_action, std::vector<bool> nullable = {});

    ~ParquetFileWriter() override;

    Status init() override;

    int64_t get_written_bytes() override;

    int64_t get_allocated_bytes() override;

    int64_t get_flush_batch_size() override;

    Status write(Chunk* chunk) override;

    FileCommitResult close() override;

private:
    arrow::Result<std::shared_ptr<::parquet::schema::GroupNode>> _make_schema(
            const std::vector<std::string>& file_column_names, const std::vector<TypeDescriptor>& type_descs,
            const std::vector<FileColumnId>& file_column_ids, const std::vector<bool>& nullable);

    static FileColumnStatistics _column_statistics(const ::parquet::FileMetaData* meta_data, int col_idx);

    static FileStatistics _statistics(const ::parquet::FileMetaData* meta_data, bool has_field_id, bool by_name);

    Status _flush_row_group();

    std::shared_ptr<::parquet::WriterProperties> _properties;
    std::shared_ptr<::parquet::schema::GroupNode> _schema;

    const std::string _location;
    std::shared_ptr<arrow::io::OutputStream> _output_stream;
    std::shared_ptr<ArrowMemoryPool> _memory_pool = std::make_shared<ArrowMemoryPool>();
    const std::vector<std::string> _column_names;
    const std::vector<TypeDescriptor> _type_descs;
    std::vector<std::unique_ptr<ColumnEvaluator>> _column_evaluators;
    TCompressionType::type _compression_type = TCompressionType::UNKNOWN_COMPRESSION;
    std::shared_ptr<ParquetWriterOptions> _writer_options;
    std::function<StatusOr<ColumnPtr>(Chunk*, size_t)> _eval_func;
    std::vector<bool> _nullable;

    std::shared_ptr<::parquet::ParquetFileWriter> _writer;
    std::shared_ptr<parquet::ChunkWriter> _rowgroup_writer;
    const std::function<void()> _rollback_action;

    // Zeroes and clears the writer's copy of the key material (the DEK and the AAD prefix).
    void wipe_key_material();

    // Per-file PME material generated in init() when encryption is enabled; the raw DEK is returned
    // to FE at commit. The writer's copy is zeroed on every path that drops it (see wipe_key_material).
    std::string _file_dek;
    std::string _aad_prefix;
};

class ParquetFileWriterFactory : public FileWriterFactory {
public:
    ParquetFileWriterFactory(std::shared_ptr<FileSystem> fs, TCompressionType::type compression_type,
                             std::map<std::string, std::string> options, std::vector<std::string> column_names,
                             std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> column_evaluators,
                             std::optional<std::vector<formats::FileColumnId>> field_ids, PriorityThreadPool* executors,
                             RuntimeState* runtime_state, std::vector<bool> nullable = {});

    Status init() override;

    StatusOr<WriterAndStream> create(const std::string& path) const override;

    // Set column-level dictionary encoding configuration
    // Must be called before init()
    void set_column_dictionary_enabled(std::unordered_map<std::string, bool> config) {
        _column_dictionary_enabled = std::move(config);
    }

    // Set column-level non-dictionary value encodings. Must be called before init().
    void set_column_encoding(std::unordered_map<std::string, std::string> config) {
        _column_encoding = std::move(config);
    }

private:
    std::shared_ptr<FileSystem> _fs;
    TCompressionType::type _compression_type = TCompressionType::UNKNOWN_COMPRESSION;
    std::optional<std::vector<formats::FileColumnId>> _field_ids;
    std::map<std::string, std::string> _options;
    std::shared_ptr<ParquetWriterOptions> _parsed_options;

    std::vector<std::string> _column_names;
    std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> _column_evaluators;
    PriorityThreadPool* _executors = nullptr;
    RuntimeState* _runtime_state = nullptr;
    std::vector<bool> _nullable;

    // Column-level dictionary encoding configuration
    std::unordered_map<std::string, bool> _column_dictionary_enabled;
    std::unordered_map<std::string, std::string> _column_encoding;
};

} // namespace starrocks::formats
