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

#include "connector/file/scanner/file_scanner.h"

#include <algorithm>
#include <cctype>
#include <memory>

#include "base/compression/compression_utils.h"
#include "base/compression/stream_decompressor.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/hash_set.h"
#include "column/vectorized_fwd.h"
#include "compute_env/load/load_stream_mgr.h"
#include "compute_env/load_path/load_path_state_helper.h"
#include "connector/file/scanner/arrow_scanner.h"
#include "connector/file/scanner/avro_cpp_scanner.h"
#include "connector/file/scanner/csv_scanner.h"
#include "connector/file/scanner/orc_scanner.h"
#include "connector/file/scanner/parquet_scanner.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "gutil/strings/substitute.h"
#include "io/compressed_input_stream.h"
#include "platform/fs_broker.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"

namespace starrocks {

FileScanner::FileScanner(starrocks::RuntimeState* state, starrocks::RuntimeProfile* profile,
                         const starrocks::TBrokerScanRangeParams& params, starrocks::ScannerCounter* counter,
                         bool schema_only)
        : _state(state),
          _profile(profile),
          _params(params),
          _counter(counter),

          _file_format_str("UNKNOWN"),
          _schema_only(schema_only) {
    if (_params.__isset.file_scan_type) {
        _file_scan_type = _params.file_scan_type;
    }
}

FileScanner::~FileScanner() = default;

void FileScanner::close() {
    if (!_schema_only) {
        ExprExecutor::close(_dest_expr_ctx, _state);
    }
    // A pipe holds everything the load received once its producer finished it, or once the scanner read the end mark
    // of its format. A reader that stops before either, or a pipe that another reader counted already, adds nothing.
    for (const auto& pipe : _stream_load_pipes) {
        if (_state != nullptr && (_read_to_format_end || pipe->finished()) && pipe->claim_received_bytes()) {
            _state->update_num_bytes_received_from_stream(pipe->total_appended_bytes());
        }
    }
    _stream_load_pipes.clear();
}

Status FileScanner::init_expr_ctx() {
    const TupleDescriptor* src_tuple_desc = _state->desc_tbl().get_tuple_descriptor(_params.src_tuple_id);

    if (src_tuple_desc == nullptr) {
        return Status::InternalError(
                strings::Substitute("Unknown source tuple descriptor, tuple_id=$0", _params.src_tuple_id));
    }

    // sources
    std::unordered_map<SlotId, SlotDescriptor*> src_slot_desc_map;
    for (const auto& slot_desc : src_tuple_desc->slots()) {
        src_slot_desc_map.emplace(slot_desc->id(), slot_desc);
    }

    for (auto slot_id : _params.src_slot_ids) {
        auto it = src_slot_desc_map.find(slot_id);
        if (it == std::end(src_slot_desc_map)) {
            _src_slot_descriptors.emplace_back(nullptr);
            continue;
        }

        _src_slot_descriptors.emplace_back(it->second);
    }

    // destination
    _dest_tuple_desc = _state->desc_tbl().get_tuple_descriptor(_params.dest_tuple_id);
    if (_dest_tuple_desc == nullptr) {
        return Status::InternalError(
                strings::Substitute("Unknown dest tuple descriptor, tuple_id=$0", _params.dest_tuple_id));
    }

    bool has_slot_id_map = _params.__isset.dest_sid_to_src_sid_without_trans;

    for (const SlotDescriptor* slot_desc : _dest_tuple_desc->slots()) {
        if (!slot_desc->is_materialized()) {
            continue;
        }

        auto it = _params.expr_of_dest_slot.find(slot_desc->id());
        if (it == std::end(_params.expr_of_dest_slot)) {
            return Status::InternalError(strings::Substitute("No expr for dest slot, id=$0, name=$1", slot_desc->id(),
                                                             slot_desc->col_name()));
        }

        ExprContext* ctx = nullptr;
        RETURN_IF_ERROR(ExprFactory::create_expr_tree(_state->obj_pool(), it->second, &ctx, _state));
        RETURN_IF_ERROR(ctx->prepare(_state));
        RETURN_IF_ERROR(ctx->open(_state));

        _dest_expr_ctx.emplace_back(ctx);

        if (has_slot_id_map) {
            auto it = _params.dest_sid_to_src_sid_without_trans.find(slot_desc->id());

            if (it == std::end(_params.dest_sid_to_src_sid_without_trans)) {
                _dest_slot_desc_mappings.emplace_back(nullptr);
            } else {
                auto _src_slot_it = src_slot_desc_map.find(it->second);
                if (_src_slot_it == std::end(src_slot_desc_map)) {
                    return Status::InternalError(strings::Substitute("No src slot $0 in src slot desc", it->second));
                }
                _dest_slot_desc_mappings.emplace_back(_src_slot_it->second);
            }
        }
    }
    return Status::OK();
}

Status FileScanner::open() {
    if (!_schema_only) {
        RETURN_IF_ERROR(init_expr_ctx());
    }

    if (_params.__isset.strict_mode) {
        _strict_mode = _params.strict_mode;
    }

    if (_params.__isset.file_scan_type) {
        _file_scan_type = _params.file_scan_type;
    }

    if (_strict_mode && !_params.__isset.dest_sid_to_src_sid_without_trans) {
        return Status::InternalError("Slot map of dest to src must be set in strict mode");
    }

    if (_params.__isset.properties) {
        auto iter = _params.properties.find("case_sensitive");
        if (iter != _params.properties.end()) {
            std::istringstream(iter->second) >> std::boolalpha >> _case_sensitive;
        }
    }
    return Status::OK();
}

void FileScanner::fill_columns_from_path(starrocks::ChunkPtr& chunk, int slot_start,
                                         const std::vector<std::string>& columns_from_path, int size) {
    // fill column with partition values.
    for (int i = 0; i < columns_from_path.size(); ++i) {
        auto slot_desc = _src_slot_descriptors.at(i + slot_start);
        if (slot_desc == nullptr) continue;
        auto col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, slot_desc->is_nullable());
        const std::string& column_from_path = columns_from_path[i];
        Slice s(column_from_path.c_str(), column_from_path.size());
        col->append_value_multiple_times(&s, size);
        chunk->append_column(std::move(col), slot_desc->id());
    }
}

StatusOr<ChunkPtr> FileScanner::materialize(const starrocks::ChunkPtr& src, starrocks::ChunkPtr& cast) {
    SCOPED_RAW_TIMER(&_counter->materialize_ns);

    if (cast->num_rows() == 0) {
        return cast;
    }

    // materialize
    ChunkPtr dest_chunk = std::make_shared<Chunk>();

    int ctx_index = 0;
    int before_rows = cast->num_rows();
    Filter filter(cast->num_rows(), 1);

    // CREATE ROUTINE LOAD routine_load_job_1
    // on table COLUMNS (k1,k2,k3=k1)
    // The column k3 and k1 will pointer to the same entity.
    // The k3 should be copied to avoid this case.
    // column_pointers is a hashset to check the repeatability.
    HashSet<uintptr_t> column_pointers;
    for (const auto& slot : _dest_tuple_desc->slots()) {
        if (!slot->is_materialized()) {
            continue;
        }

        int dest_index = ctx_index++;
        ExprContext* ctx = _dest_expr_ctx[dest_index];
        ASSIGN_OR_RETURN(auto col, ctx->evaluate(cast.get()));
        auto col_pointer = reinterpret_cast<uintptr_t>(col.get());
        if (column_pointers.contains(col_pointer)) {
            col = col->clone();
        } else {
            column_pointers.emplace(col_pointer);
        }

        col = ColumnHelper::unfold_const_column(slot->type(), cast->num_rows(), col);

        // The column builder in ctx->evaluate may build column as non-nullable.
        // See be/src/column/column_builder.h#L79.
        if (!col->is_nullable()) {
            col = ColumnHelper::cast_to_nullable_column(std::move(col));
        }

        dest_chunk->append_column(col, slot->id());

        if (src != nullptr && col->is_nullable() && col->has_null()) {
            if (_strict_mode && _dest_slot_desc_mappings[dest_index] != nullptr) {
                ColumnPtr& src_col = src->get_column_by_slot_id(_dest_slot_desc_mappings[dest_index]->id());

                for (int i = 0; i < col->size(); ++i) {
                    if (!col->is_null(i) || src_col->is_null(i) || !filter[i]) {
                        continue;
                    }

                    filter[i] = 0;
                    _error_counter++;

                    if (_state->enable_log_rejected_record()) {
                        std::stringstream error_msg;
                        error_msg << "Value '" << src_col->debug_item(i) << "' is out of range. "
                                  << "The type of '" << slot->col_name() << "' is " << slot->type().debug_string();
                        // TODO(meegoo): support other file format
                        LoadPathStateHelper::append_rejected_record_to_file(_state, src->rebuild_csv_row(i, ","),
                                                                            error_msg.str(), "");
                    }

                    // avoid print too many debug log
                    if (_error_counter > 50) {
                        continue;
                    }
                    std::stringstream error_msg;
                    error_msg << "Value '" << src_col->debug_item(i) << "' is out of range. "
                              << "The type of '" << slot->col_name() << "' is " << slot->type().debug_string();
                    LoadPathStateHelper::append_error_msg_to_file(_state, src->debug_row(i), error_msg.str());
                }
            }
        }
    }

    dest_chunk->filter(filter);
    _counter->num_rows_filtered += (before_rows - dest_chunk->num_rows());

    return dest_chunk;
}

Status FileScanner::create_sequential_file(const TBrokerRangeDesc& range_desc, const TNetworkAddress& address,
                                           const TBrokerScanRangeParams& params,
                                           std::shared_ptr<SequentialFile>* file) {
    CompressionTypePB compression = CompressionTypePB::DEFAULT_COMPRESSION;
    // JSON stream load (FILE_STREAM) decompresses internally via CompressedStreamLoadPipeReader
    // in JsonReader::_read_file_stream(). Wrapping the pipe in a CompressedInputStream here would
    // both double-decompress and break the down_cast<StreamLoadPipeInputStream*> in
    // _read_file_stream() (the stream becomes a CompressedInputStream), causing a crash.
    if (range_desc.file_type == TFileType::FILE_STREAM && range_desc.format_type == TFileFormatType::FORMAT_JSON) {
        compression = CompressionTypePB::NO_COMPRESSION;
    } else if (range_desc.__isset.compression_type) {
        // Prefer explicit compression type if provided by FE
        compression = CompressionUtils::to_compression_pb(range_desc.compression_type);
    } else if (range_desc.format_type == TFileFormatType::FORMAT_CSV_PLAIN) {
        compression = CompressionTypePB::NO_COMPRESSION;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_CSV_GZ) {
        compression = CompressionTypePB::GZIP;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_CSV_BZ2) {
        compression = CompressionTypePB::BZIP2;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_CSV_LZ4_FRAME) {
        compression = CompressionTypePB::LZ4_FRAME;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_CSV_DEFLATE) {
        compression = CompressionTypePB::DEFLATE;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_CSV_ZSTD) {
        compression = CompressionTypePB::ZSTD;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_JSON) {
        // Try to infer compression from file suffix for JSON if not explicitly set
        // Extract extension after last '.' in the filename part
        std::string path = range_desc.path;
        // get filename after last '/'
        size_t slash = path.find_last_of('/');
        std::string filename = (slash == std::string::npos) ? path : path.substr(slash + 1);
        size_t dot = filename.find_last_of('.');
        if (dot != std::string::npos && dot + 1 < filename.size()) {
            std::string ext = filename.substr(dot + 1);
            // normalize to lower case
            std::transform(ext.begin(), ext.end(), ext.begin(), [](unsigned char c) { return std::tolower(c); });
            compression = CompressionUtils::to_compression_pb(ext);
            if (compression == CompressionTypePB::UNKNOWN_COMPRESSION) {
                // Treat unknown as no compression
                compression = CompressionTypePB::NO_COMPRESSION;
            }
        } else {
            compression = CompressionTypePB::NO_COMPRESSION;
        }
    } else if (range_desc.format_type == TFileFormatType::FORMAT_AVRO) {
        compression = CompressionTypePB::NO_COMPRESSION;
    } else if (range_desc.format_type == TFileFormatType::FORMAT_ARROW) {
        compression = CompressionTypePB::NO_COMPRESSION;
    } else {
        return Status::NotSupported("Unsupported compression algorithm: " + std::to_string(range_desc.format_type));
    }

    std::shared_ptr<SequentialFile> src_file;
    switch (range_desc.file_type) {
    case TFileType::FILE_LOCAL: {
        ASSIGN_OR_RETURN(src_file, FileSystem::Default()->new_sequential_file(range_desc.path));
        break;
    }
    case TFileType::FILE_STREAM: {
        auto* query_execution_services = _state->query_execution_services();
        auto pipe = query_execution_services->runtime->load_stream_mgr->get(range_desc.load_id);
        if (pipe == nullptr) {
            std::stringstream ss("Invalid or outdated load id ");
            range_desc.load_id.printTo(ss);
            return Status::InternalError(std::string(ss.str()));
        }
        _stream_load_pipes.push_back(pipe);
        auto stream = std::make_shared<StreamLoadPipeInputStream>(std::move(pipe));
        src_file = std::make_shared<SequentialFile>(std::move(stream), "stream-load-pipe");
        break;
    }
    case TFileType::FILE_BROKER: {
        if (params.__isset.use_broker && !params.use_broker) {
            ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateUniqueFromString(range_desc.path, FSOptions(&params)));
            ASSIGN_OR_RETURN(auto file, fs->new_sequential_file(range_desc.path));
            src_file = std::shared_ptr<SequentialFile>(std::move(file));
            break;
        } else {
            int64_t timeout_ms = _state->query_options().query_timeout * 1000 / 4;
            timeout_ms = std::max(timeout_ms, static_cast<int64_t>(DEFAULT_TIMEOUT_MS));
            BrokerFileSystem fs_broker(address, params.properties, timeout_ms);
            ASSIGN_OR_RETURN(auto broker_file, fs_broker.new_sequential_file(range_desc.path));
            src_file = std::shared_ptr<SequentialFile>(std::move(broker_file));
            break;
        }
    }
    }
    if (compression == CompressionTypePB::NO_COMPRESSION || compression == CompressionTypePB::DEFAULT_COMPRESSION) {
        *file = src_file;
        return Status::OK();
    }

    using DecompressorPtr = std::shared_ptr<StreamDecompressor>;
    ASSIGN_OR_RETURN(auto dec, StreamDecompressor::create_decompressor(compression));
    auto stream = std::make_unique<io::CompressedInputStream>(src_file->stream(), DecompressorPtr(dec.release()));
    *file = std::make_shared<SequentialFile>(std::move(stream), range_desc.path);
    return Status::OK();
}

Status FileScanner::create_random_access_file(const TBrokerRangeDesc& range_desc, const TNetworkAddress& address,
                                              const TBrokerScanRangeParams& params, CompressionTypePB compression,
                                              std::shared_ptr<RandomAccessFile>* file) {
    std::shared_ptr<RandomAccessFile> src_file;
    switch (range_desc.file_type) {
    case TFileType::FILE_LOCAL: {
        ASSIGN_OR_RETURN(src_file, FileSystem::Default()->new_random_access_file(range_desc.path));
        break;
    }
    case TFileType::FILE_BROKER: {
        if (params.__isset.use_broker && !params.use_broker) {
            ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateUniqueFromString(range_desc.path, FSOptions(&params)));
            ASSIGN_OR_RETURN(auto file, fs->new_random_access_file(RandomAccessFileOptions(), range_desc.path));
            src_file = std::shared_ptr<RandomAccessFile>(std::move(file));
            break;
        } else {
            int64_t timeout_ms = _state->query_options().query_timeout * 1000 / 4;
            timeout_ms = std::max(timeout_ms, static_cast<int64_t>(DEFAULT_TIMEOUT_MS));
            BrokerFileSystem fs_broker(address, params.properties, timeout_ms);
            ASSIGN_OR_RETURN(auto broker_file, fs_broker.new_random_access_file(range_desc.path));
            src_file = std::shared_ptr<RandomAccessFile>(std::move(broker_file));
            break;
        }
    }
    case TFileType::FILE_STREAM:
        return Status::NotSupported("Does not support create random-access file from file stream");
    }
    if (compression == CompressionTypePB::NO_COMPRESSION) {
        *file = src_file;
        return Status::OK();
    } else {
        return Status::NotSupported("Does not support compressed random-access file");
    }
}

void FileScanner::merge_schema(const std::vector<std::vector<SlotDescriptor>>& input,
                               std::vector<SlotDescriptor>* output) {
    if (output == nullptr) {
        return;
    }

    std::vector<std::shared_ptr<SlotDescriptor>> merged_schema;
    std::map<std::string, size_t> merged_schema_index;
    for (const auto& schema : input) {
        for (const auto& slot : schema) {
            auto col = std::string(slot.col_name());
            auto itr = merged_schema_index.find(col);
            if (itr == merged_schema_index.end()) {
                merged_schema.emplace_back(std::make_shared<SlotDescriptor>(merged_schema.size(),
                                                                            std::string(slot.col_name()), slot.type()));
                merged_schema_index.emplace(std::string(slot.col_name()), merged_schema.size() - 1);
            } else {
                const auto& merged_type = merged_schema[itr->second]->type();
                const auto& slot_type = slot.type();
                // handle conflicted types.
                if (merged_type != slot_type) {
                    merged_schema[itr->second] =
                            std::make_shared<SlotDescriptor>(slot.id(), std::string(slot.col_name()),
                                                             TypeDescriptor::promote_types(merged_type, slot_type));
                }
            }
        }
    }

    for (size_t i = 0; i < merged_schema.size(); ++i) {
        const auto& schema = merged_schema[i];
        output->emplace_back(i, std::string(schema->col_name()), schema->type());
    }
}

void FileScanner::sample_files(size_t total_file_count, int64_t sample_file_count,
                               std::vector<size_t>* sample_file_indexes) {
    if (sample_file_count == 0 || total_file_count == 0) {
        return;
    }

    // select the last file if sample only 1 file or total only 1 file
    if (sample_file_count == 1 || total_file_count == 1) {
        sample_file_indexes->emplace_back(total_file_count - 1);
        return;
    }

    // select the first file, the last file, and some middle files with fixed step
    // use double step to get a good precision.
    double step;
    if (sample_file_count <= 0 || sample_file_count >= total_file_count) {
        // sample all files
        step = 1;
    } else {
        step = static_cast<double>(total_file_count - 1) / (sample_file_count - 1);
    }

    double next_index = 0;
    size_t i = 0;
    while (i < total_file_count - 1) {
        sample_file_indexes->emplace_back(i);
        next_index += step;
        i = static_cast<size_t>(std::round(next_index));
    }
    sample_file_indexes->emplace_back(total_file_count - 1);
}

Status FileScanner::csv_split_offsets(RuntimeState* state, const TBrokerScanRange& scan_range, int64_t split_size,
                                      std::vector<std::vector<int64_t>>* offsets) {
    offsets->clear();
    offsets->reserve(scan_range.ranges.size());

    // One counter for the whole request rather than one thrown away per file. There is no query
    // profile to hang this off - the frontend asks for boundaries outside any fragment - so the
    // totals are logged instead. Without them the only trace of a pass that reads every candidate
    // file end to end, and that the load waits on, would be the frontend's line saying it finished.
    RuntimeProfile profile{"csv_split_offsets", false};
    ScannerCounter counter{};

    // Reported however this returns. A file that fails part way through leaves the frontend loading
    // everything whole, and the reads already done are exactly what an operator needs to see to
    // explain the time that bought nothing - so the failing path is the one where this matters most.
    DeferOp report([&] {
        LOG(INFO) << "csv split discovery framed " << offsets->size() << " of " << scan_range.ranges.size()
                  << " files in " << (counter.file_read_ns / 1000000) << "ms of reads over " << counter.file_read_count
                  << " reads, " << state->num_bytes_scan_from_source() << " bytes";
    });

    for (const auto& range : scan_range.ranges) {
        auto one_file = scan_range;
        one_file.ranges = {range};

        CSVScanner scanner(state, &profile, one_file, &counter, true);

        std::vector<int64_t> file_offsets;
        RETURN_IF_ERROR(scanner.get_split_offsets(split_size, &file_offsets));
        offsets->emplace_back(std::move(file_offsets));
    }

    return Status::OK();
}

Status FileScanner::sample_schema(RuntimeState* state, const TBrokerScanRange& scan_range,
                                  std::vector<SlotDescriptor>* schema) {
    std::vector<std::vector<SlotDescriptor>> schemas;
    // lowercase_name: <file_path, original_name>
    std::map<std::string, std::pair<std::string, std::string>> unique_names;

    // sample some files.
    std::vector<size_t> sample_file_indexes;
    sample_files(scan_range.ranges.size(), scan_range.params.schema_sample_file_count, &sample_file_indexes);

    for (auto i : sample_file_indexes) {
        // sample range only contains 1 file.
        auto sample_range = scan_range;
        sample_range.ranges = {sample_range.ranges[i]};

        RuntimeProfile profile{"dummy_profile", false};
        ScannerCounter counter{};
        std::unique_ptr<FileScanner> p_scanner;

        auto tp = sample_range.ranges[0].format_type;
        switch (tp) {
        case TFileFormatType::FORMAT_PARQUET:
            p_scanner = std::make_unique<ParquetScanner>(state, &profile, sample_range, &counter, true);
            break;

        case TFileFormatType::FORMAT_ORC:
            p_scanner = std::make_unique<ORCScanner>(state, &profile, sample_range, &counter, true);
            break;

        case TFileFormatType::FORMAT_CSV_PLAIN:
        case TFileFormatType::FORMAT_CSV_GZ:
        case TFileFormatType::FORMAT_CSV_BZ2:
        case TFileFormatType::FORMAT_CSV_LZ4_FRAME:
        case TFileFormatType::FORMAT_CSV_DEFLATE:
        case TFileFormatType::FORMAT_CSV_ZSTD:
            p_scanner = std::make_unique<CSVScanner>(state, &profile, sample_range, &counter, true);
            break;

        case TFileFormatType::FORMAT_AVRO:
            p_scanner = std::make_unique<AvroCppScanner>(state, &profile, sample_range, &counter, true);
            break;

        case TFileFormatType::FORMAT_ARROW:
            p_scanner = std::make_unique<ArrowScanner>(state, &profile, sample_range, &counter, true);
            break;

        default:
            auto err_msg = fmt::format("get file schema failed, format: {} not supported", to_string(tp));
            LOG(WARNING) << err_msg;
            return Status::InvalidArgument(err_msg);
        }

        auto st = p_scanner->open();
        // Opening a scanner on an empty file may return EOF, but the file schema is still available, such as ORC file
        if (!st.ok() && !st.is_end_of_file()) {
            LOG(WARNING) << "open file scanner failed: " << st;
            return st;
        }

        DeferOp defer([&p_scanner] { p_scanner->close(); });

        std::vector<SlotDescriptor> schema;
        RETURN_IF_ERROR_WITH_WARN(p_scanner->get_schema(&schema), "get schema failed: ");

        // Column names are case insensitive.
        // Check duplicated column names.
        for (const auto& slot : schema) {
            std::string name(slot.col_name());
            auto lowercase_name = boost::algorithm::to_lower_copy(name);

            auto itr = unique_names.find(lowercase_name);
            if (itr == unique_names.end()) {
                unique_names.emplace(lowercase_name,
                                     std::pair<std::string, std::string>(sample_range.ranges[0].path, name));
            } else if (name != itr->second.second) {
                std::string err_msg;
                // Duplicated column name in the same file.
                if (itr->second.first == sample_range.ranges[0].path) {
                    err_msg = fmt::format("Identical names in upper/lower cases, file: [{}], column names: [{}] [{}]",
                                          sample_range.ranges[0].path, itr->second.second, name);
                } else {
                    err_msg = fmt::format("Identical names in upper/lower cases, files: [{}] [{}], names: [{}] [{}]",
                                          sample_range.ranges[0].path, itr->second.first, name, itr->second.second);
                }
                LOG(WARNING) << err_msg;
                return Status::NotSupported(err_msg);
            }
        }

        schemas.emplace_back(std::move(schema));
    }

    if (schemas.empty()) return Status::InvalidArgument("get an empty schema");

    merge_schema(schemas, schema);

    return Status::OK();
}

} // namespace starrocks
