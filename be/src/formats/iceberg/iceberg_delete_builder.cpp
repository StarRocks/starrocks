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

#include "formats/iceberg/iceberg_delete_builder.h"

#include <roaring/roaring64.h>
#include <zlib.h>

#include <limits>

#include "base/utility/defer_op.h"
#include "cache/scan/cache_input_stream.h"
#include "cache/scan/shared_buffered_input_stream.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "formats/deletion_bitmap.h"
#include "formats/file_input_stream.h"
#include "formats/orc/orc_chunk_reader.h"
#include "formats/orc/orc_input_stream.h"
#include "formats/parquet/file_reader.h"
#include "formats/scan_context.h"
#include "formats/utils.h"
#include "gen_cpp/Types_types.h"
#include "gutil/endian.h"
#include "runtime/chunk_helper.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage_primitive/predicate_tree/predicate_tree.h"

namespace starrocks::formats {

struct IcebergColumnMeta {
    int64_t id;
    std::string col_name;
    TPrimitiveType::type type;
};

static const IcebergColumnMeta k_delete_file_path{
        .id = INT32_MAX - 101, .col_name = "file_path", .type = TPrimitiveType::VARCHAR};

static const IcebergColumnMeta k_delete_file_pos{
        .id = INT32_MAX - 102, .col_name = "pos", .type = TPrimitiveType::BIGINT};

namespace {

// Calls cb once per run of consecutive rows with the same file_path. Delete files are sorted by
// (file_path, pos), so a file referencing one data file is a single run per chunk.
// Without file_path (read_positions) the whole chunk is one run with an empty file_path.
Status visit_position_delete_ranges(const ChunkPtr& chunk, bool with_file_path,
                                    const IcebergPositionDeleteReader::RangeCallback& cb) {
    const ColumnPtr& pos = chunk->get_column_by_slot_id(k_delete_file_pos.id);
    const ColumnPtr* file_path = with_file_path ? &chunk->get_column_by_slot_id(k_delete_file_path.id) : nullptr;
    if (pos == nullptr || (file_path != nullptr && *file_path == nullptr)) {
        return Status::InternalError("position-delete chunk is missing file_path/pos columns");
    }
    const size_t num_rows = chunk->num_rows();
    if (num_rows == 0) {
        return Status::OK();
    }
    if (pos->has_null() || (file_path != nullptr && (*file_path)->has_null())) {
        return Status::InternalError("position-delete file has a NULL file_path or pos");
    }
    const auto* positions = dynamic_cast<const Int64Column*>(ColumnHelper::get_data_column(pos.get()));
    if (file_path == nullptr) {
        if (positions != nullptr) {
            cb(Slice(), positions->immutable_data().data(), num_rows);
            return Status::OK();
        }
        for (size_t i = 0; i < num_rows; i++) {
            const int64_t p = pos->get(i).get_int64();
            cb(Slice(), &p, 1);
        }
        return Status::OK();
    }
    const auto* paths = dynamic_cast<const BinaryColumn*>(ColumnHelper::get_data_column(file_path->get()));
    if (paths == nullptr || positions == nullptr) {
        for (size_t i = 0; i < num_rows; i++) {
            const int64_t p = pos->get(i).get_int64();
            cb((*file_path)->get(i).get_slice(), &p, 1);
        }
        return Status::OK();
    }
    const int64_t* pos_data = positions->immutable_data().data();
    size_t run_start = 0;
    Slice run_path = paths->get_slice(0);
    for (size_t i = 1; i < num_rows; i++) {
        Slice path = paths->get_slice(i);
        if (path != run_path) {
            cb(run_path, pos_data + run_start, i - run_start);
            run_start = i;
            run_path = path;
        }
    }
    cb(run_path, pos_data + run_start, num_rows - run_start);
    return Status::OK();
}

std::vector<SlotDescriptor*> position_delete_slots(bool with_file_path) {
    if (with_file_path) {
        return {&(IcebergDeleteFileMeta::get_delete_file_path_slot()),
                &(IcebergDeleteFileMeta::get_delete_file_pos_slot())};
    }
    return {&(IcebergDeleteFileMeta::get_delete_file_pos_slot())};
}

Status read_parquet_rows(RandomAccessFile* file, int64_t length, int32_t chunk_size, const std::string& timezone,
                         const FormatScannerOptions& options, FormatScannerStats* stats, bool with_file_path,
                         const TParquetEncryptionInfo* encryption_info,
                         const IcebergPositionDeleteReader::RangeCallback& cb) {
    std::unique_ptr<parquet::FileReader> reader;
    try {
        reader = std::make_unique<parquet::FileReader>(chunk_size, file, length);
    } catch (std::exception& e) {
        const auto s = strings::Substitute(
                "IcebergPositionDeleteReader: create parquet::FileReader failed. reason = $0", e.what());
        LOG(WARNING) << s;
        return Status::InternalError(s);
    }

    std::vector<SlotDescriptor*> slot_descriptors = position_delete_slots(with_file_path);

    std::vector<FormatColumnInfo> columns;
    for (size_t i = 0; i < slot_descriptors.size(); i++) {
        FormatColumnInfo column;
        column.slot_desc = slot_descriptors[i];
        column.idx_in_chunk = i;
        column.decode_needed = true;
        columns.emplace_back(column);
    }

    std::vector<TIcebergSchemaField> schema_fields;
    for (const auto* slot : slot_descriptors) {
        TIcebergSchemaField field;
        field.__set_field_id(slot->id());
        field.__set_name(std::string(slot->col_name()));
        schema_fields.push_back(field);
    }
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields(schema_fields);

    std::atomic<int32_t> lazy_column_coalesce_counter = 0;
    // TODO: Remove this empty placeholder once FileReader supports a null predicate tree for predicate-free scans.
    PredicateTree predicate_tree;
    FormatScanContext format_scan_context;
    format_scan_context.timezone = timezone;
    format_scan_context.materialized_columns = std::move(columns);
    format_scan_context.stats = stats;
    format_scan_context.options = options;
    format_scan_context.options.enable_split_tasks = false;
    format_scan_context.lake_schema = &iceberg_schema;
    format_scan_context.scan_range_offset = 0;
    format_scan_context.scan_range_length = length;
    format_scan_context.lazy_column_coalesce_counter = &lazy_column_coalesce_counter;
    format_scan_context.predicate_tree = &predicate_tree;
    // The delete file's own PME key material (nullptr for plaintext). The reader decrypts the footer and
    // pages with it, exactly as for a data file.
    format_scan_context.parquet_encryption_info = encryption_info;
    RETURN_IF_ERROR(reader->init(&format_scan_context));

    while (true) {
        ASSIGN_OR_RETURN(ChunkPtr chunk, RuntimeChunkHelper::new_chunk_checked(slot_descriptors, chunk_size));
        Status status = reader->get_next(&chunk);
        if (status.is_end_of_file()) {
            break;
        }
        RETURN_IF_ERROR(status);
        RETURN_IF_ERROR(visit_position_delete_ranges(chunk, with_file_path, cb));
    }
    return Status::OK();
}

Status read_orc_rows(RandomAccessFile* file, const std::string& path, int64_t length, int32_t chunk_size,
                     const std::string& timezone, bool with_file_path,
                     const IcebergPositionDeleteReader::RangeCallback& cb) {
    std::vector<SlotDescriptor*> slot_descriptors = position_delete_slots(with_file_path);

    auto input_stream = std::make_unique<ORCHdfsFileStream>(file, length, nullptr);
    std::unique_ptr<orc::Reader> reader;
    try {
        orc::ReaderOptions options;
        reader = createReader(std::move(input_stream), options);
    } catch (std::exception& e) {
        auto s = strings::Substitute("IcebergPositionDeleteReader: create orc::Reader failed. reason = $0", e.what());
        LOG(WARNING) << s;
        return Status::InternalError(s);
    }

    auto orc_reader = std::make_unique<OrcChunkReader>(chunk_size, slot_descriptors);
    orc_reader->disable_broker_load_mode();
    orc_reader->set_current_file_name(path);
    RETURN_IF_ERROR(orc_reader->set_timezone(timezone));
    RETURN_IF_ERROR(orc_reader->init(std::move(reader)));

    orc::RowReader::ReadPosition position;
    while (true) {
        Status s = orc_reader->read_next(&position);
        if (s.is_end_of_file()) {
            break;
        }
        RETURN_IF_ERROR(s);
        ASSIGN_OR_RETURN(ChunkPtr chunk, orc_reader->get_chunk());
        RETURN_IF_ERROR(visit_position_delete_ranges(chunk, with_file_path, cb));
    }
    return Status::OK();
}

Status read_position_delete_file(RandomAccessFile* file, const std::string& path, int64_t length,
                                 const std::string& format, int32_t chunk_size, const std::string& timezone,
                                 const FormatScannerOptions& options, FormatScannerStats* stats, bool with_file_path,
                                 const TParquetEncryptionInfo* encryption_info,
                                 const IcebergPositionDeleteReader::RangeCallback& cb) {
    FormatScannerStats local_stats;
    if (stats == nullptr) {
        stats = &local_stats;
    }
    if (format == PARQUET) {
        return read_parquet_rows(file, length, chunk_size, timezone, options, stats, with_file_path, encryption_info,
                                 cb);
    }
    if (format == ORC) {
        if (encryption_info != nullptr) {
            return Status::NotSupported("encrypted Iceberg position-delete files are only supported in Parquet format");
        }
        return read_orc_rows(file, path, length, chunk_size, timezone, with_file_path, cb);
    }
    return Status::NotSupported(strings::Substitute("unsupported iceberg position-delete file format: $0", format));
}

} // namespace

Status IcebergPositionDeleteReader::read_rows(RandomAccessFile* file, const std::string& path, int64_t length,
                                              const std::string& format, int32_t chunk_size,
                                              const std::string& timezone, const FormatScannerOptions& options,
                                              FormatScannerStats* stats, const TParquetEncryptionInfo* encryption_info,
                                              const RowCallback& cb) {
    return read_rows(file, path, length, format, chunk_size, timezone, options, stats, encryption_info,
                     RangeCallback([&cb](const Slice& file_path, const int64_t* pos, size_t num_rows) {
                         for (size_t i = 0; i < num_rows; i++) {
                             cb(file_path, pos[i]);
                         }
                     }));
}

Status IcebergPositionDeleteReader::read_rows(RandomAccessFile* file, const std::string& path, int64_t length,
                                              const std::string& format, int32_t chunk_size,
                                              const std::string& timezone, const FormatScannerOptions& options,
                                              FormatScannerStats* stats, const TParquetEncryptionInfo* encryption_info,
                                              const RangeCallback& cb) {
    return read_position_delete_file(file, path, length, format, chunk_size, timezone, options, stats, true,
                                     encryption_info, cb);
}

Status IcebergPositionDeleteReader::read_positions(RandomAccessFile* file, const std::string& path, int64_t length,
                                                   const std::string& format, int32_t chunk_size,
                                                   const std::string& timezone, const FormatScannerOptions& options,
                                                   FormatScannerStats* stats,
                                                   const TParquetEncryptionInfo* encryption_info,
                                                   const PositionsCallback& cb) {
    return read_position_delete_file(file, path, length, format, chunk_size, timezone, options, stats, false,
                                     encryption_info,
                                     [&cb](const Slice&, const int64_t* pos, size_t num_rows) { cb(pos, num_rows); });
}

StatusOr<std::unique_ptr<RandomAccessFile>> IcebergDeleteBuilder::open_random_access_file(
        const TIcebergDeleteFile& delete_file, int64_t offset, int64_t size, FormatScannerStats& fs_stats,
        FormatScannerStats& app_stats, std::shared_ptr<SharedBufferedInputStream>& shared_buffered_input_stream,
        std::shared_ptr<CacheInputStream>& cache_input_stream) const {
    const FileInputStreamOptions options{.fs = _ctx.fs,
                                         .file_path = delete_file.full_path,
                                         .file_size = delete_file.length,
                                         .fs_stats = &fs_stats,
                                         .app_stats = &app_stats,
                                         .datacache_options = _ctx.datacache_options};
    ASSIGN_OR_RETURN(auto file, create_random_access_file(shared_buffered_input_stream, cache_input_stream, options));
    std::vector<SharedBufferedInputStream::IORange> io_ranges{};
    const int64_t end = offset + size;
    while (offset < end) {
        const int64_t remain_length =
                std::min(static_cast<int64_t>(config::io_coalesce_read_max_buffer_size), end - offset);
        io_ranges.emplace_back(offset, remain_length);
        offset += remain_length;
    }

    RETURN_IF_ERROR(shared_buffered_input_stream->set_io_ranges(io_ranges));
    return file;
}

// deletion-vector-v1 blob: [4B BE length][4B magic][roaring64 bitmap][4B BE CRC-32].
static constexpr int64_t kDvLengthSize = 4;
static constexpr int64_t kDvMagicSize = 4;
static constexpr int64_t kDvCrcSize = 4;
static constexpr int64_t kDvMinSize = kDvLengthSize + kDvMagicSize + 8 + kDvCrcSize;
static constexpr uint32_t kDvMagic = 1681511377; // bytes {0xD1, 0xD3, 0x39, 0x64}

Status IcebergDeleteBuilder::parse_deletion_vector_blob(const uint8_t* blob, int64_t content_size,
                                                        DeletionBitmap* bitmap) {
    if (content_size < kDvMinSize) {
        return Status::InternalError(
                strings::Substitute("Iceberg deletion vector blob too small: content_size_in_bytes=$0", content_size));
    }

    uint32_t blob_length;
    memcpy(&blob_length, blob, kDvLengthSize);
    if (LittleEndian::IsLittleEndian()) {
        blob_length = BigEndian::ToHost32(blob_length);
    }
    const int64_t expected_length = content_size - kDvLengthSize - kDvCrcSize;
    if (static_cast<int64_t>(blob_length) != expected_length) {
        return Status::InternalError(strings::Substitute(
                "Iceberg deletion vector length mismatch: prefix=$0, expected=$1", blob_length, expected_length));
    }

    uint32_t magic_number;
    memcpy(&magic_number, blob + kDvLengthSize, kDvMagicSize);
    if (!LittleEndian::IsLittleEndian()) {
        magic_number = LittleEndian::ToHost32(magic_number);
    }
    if (magic_number != kDvMagic) {
        return Status::InternalError(
                strings::Substitute("Iceberg deletion vector unexpected magic number: $0", magic_number));
    }

    uint32_t expected_crc;
    memcpy(&expected_crc, blob + content_size - kDvCrcSize, kDvCrcSize);
    expected_crc = BigEndian::ToHost32(expected_crc);
    const uint32_t actual_crc = crc32(0, blob + kDvLengthSize, blob_length);
    if (actual_crc != expected_crc) {
        return Status::InternalError(strings::Substitute(
                "Iceberg deletion vector CRC-32 mismatch: actual=$0, expected=$1", actual_crc, expected_crc));
    }

    const char* bitmap_ptr = reinterpret_cast<const char*>(blob) + kDvLengthSize + kDvMagicSize;
    const size_t bitmap_length = content_size - kDvLengthSize - kDvMagicSize - kDvCrcSize;
    const size_t serialized_size = roaring64_bitmap_portable_deserialize_size(bitmap_ptr, bitmap_length);
    if (serialized_size != bitmap_length) {
        return Status::InternalError(
                strings::Substitute("Iceberg deletion vector bitmap length mismatch: parsed=$0, expected=$1",
                                    serialized_size, bitmap_length));
    }
    roaring64_bitmap_t* deserialized = roaring64_bitmap_portable_deserialize_safe(bitmap_ptr, bitmap_length);
    if (deserialized == nullptr) {
        return Status::InternalError("Failed to deserialize Iceberg deletion vector roaring64 bitmap");
    }
    DeferOp free_bitmap([&deserialized] { roaring64_bitmap_free(deserialized); });
    const char* reason = nullptr;
    if (!roaring64_bitmap_internal_validate(deserialized, &reason)) {
        return Status::InternalError(strings::Substitute("Invalid Iceberg deletion vector bitmap: $0", reason));
    }

    bitmap->merge(deserialized);
    return Status::OK();
}

Status IcebergDeleteBuilder::build_deletion_vector(const TIcebergDeleteFile& delete_file) const {
    if (!delete_file.__isset.content_offset || !delete_file.__isset.content_size_in_bytes) {
        return Status::InternalError("Iceberg deletion vector missing content_offset/content_size_in_bytes");
    }
    const int64_t content_offset = delete_file.content_offset;
    const int64_t content_size = delete_file.content_size_in_bytes;
    if (content_offset < 0 || content_size < kDvMinSize ||
        content_size - kDvLengthSize - kDvCrcSize > std::numeric_limits<uint32_t>::max() || delete_file.length < 0 ||
        content_offset > delete_file.length || content_size > delete_file.length - content_offset) {
        return Status::InvalidArgument(
                strings::Substitute("Invalid Iceberg deletion vector range: path=$0, offset=$1, size=$2, file_size=$3",
                                    delete_file.full_path, content_offset, content_size, delete_file.length));
    }

    FormatScannerStats app_stats;
    FormatScannerStats fs_stats;
    std::shared_ptr<SharedBufferedInputStream> shared_buffered_input_stream;
    std::shared_ptr<CacheInputStream> cache_input_stream;
    ASSIGN_OR_RETURN(auto file, open_random_access_file(delete_file, content_offset, content_size, fs_stats, app_stats,
                                                        shared_buffered_input_stream, cache_input_stream));

    std::vector<uint8_t> blob;
    TRY_CATCH_BAD_ALLOC(blob.resize(content_size));
    RETURN_IF_ERROR(file->read_at_fully(content_offset, blob.data(), content_size));

    RETURN_IF_ERROR(parse_deletion_vector_blob(blob.data(), content_size, _deletion_bitmap.get()));

    accumulate_position_delete_io(app_stats, fs_stats, cache_input_stream, shared_buffered_input_stream);
    add_delete_file_audit_bytes(fs_stats, cache_input_stream);
    return Status::OK();
}

Status IcebergDeleteBuilder::build(const TIcebergDeleteFile& delete_file, const std::string& format) const {
    FormatScannerStats app_stats;
    FormatScannerStats fs_stats;
    std::shared_ptr<SharedBufferedInputStream> shared_buffered_input_stream;
    std::shared_ptr<CacheInputStream> cache_input_stream;

    ASSIGN_OR_RETURN(auto file, open_random_access_file(delete_file, 0, delete_file.length, fs_stats, app_stats,
                                                        shared_buffered_input_stream, cache_input_stream));

    // A position-delete file in an encrypted table carries its own per-file key; both read paths below need it.
    const TParquetEncryptionInfo* encryption_info =
            delete_file.__isset.parquet_encryption_info ? &delete_file.parquet_encryption_info : nullptr;
    if (delete_file.__isset.references_only_data_file && delete_file.references_only_data_file) {
        // Every row references this data file: the file_path column is not read at all.
        RETURN_IF_ERROR(IcebergPositionDeleteReader::read_positions(
                file.get(), delete_file.full_path, delete_file.length, format, _ctx.chunk_size,
                _ctx.scan_context->timezone, _ctx.scan_context->options, &app_stats, encryption_info,
                [this](const int64_t* pos, size_t num_rows) {
                    _deletion_bitmap->add_values(reinterpret_cast<const uint64_t*>(pos), num_rows);
                }));
    } else {
        RETURN_IF_ERROR(IcebergPositionDeleteReader::read_rows(
                file.get(), delete_file.full_path, delete_file.length, format, _ctx.chunk_size,
                _ctx.scan_context->timezone, _ctx.scan_context->options, &app_stats, encryption_info,
                IcebergPositionDeleteReader::RangeCallback(
                        [this](const Slice& file_path, const int64_t* pos, size_t num_rows) {
                            if (file_path == _ctx.data_file_path) {
                                _deletion_bitmap->add_values(reinterpret_cast<const uint64_t*>(pos), num_rows);
                            }
                        })));
    }
    accumulate_position_delete_io(app_stats, fs_stats, cache_input_stream, shared_buffered_input_stream);
    add_delete_file_audit_bytes(fs_stats, cache_input_stream);
    return Status::OK();
}

void IcebergDeleteBuilder::add_delete_file_audit_bytes(
        const FormatScannerStats& fs_stats, const std::shared_ptr<CacheInputStream>& cache_input_stream) const {
    if (_ctx.scan_context == nullptr || _ctx.scan_context->stats == nullptr) {
        return;
    }
    FormatScannerStats* stats = _ctx.scan_context->stats;
    stats->delete_file_remote_bytes += fs_stats.bytes_read;
    if (cache_input_stream != nullptr) {
        const CacheInputStream::Stats& cache_stats = cache_input_stream->stats();
        stats->delete_file_cache_bytes += cache_stats.read_block_cache_bytes + cache_stats.read_peer_cache_bytes;
    }
}

Status IcebergDeleteBuilder::build_parquet(const TIcebergDeleteFile& delete_file) const {
    return build(delete_file, PARQUET);
}

Status IcebergDeleteBuilder::build_orc(const TIcebergDeleteFile& delete_file) const {
    return build(delete_file, ORC);
}

Status IcebergDeleteBuilder::build_position_delete(const TIcebergDeleteFile& delete_file,
                                                   THdfsFileFormat::type data_file_format) const {
    auto format = delete_file.__isset.file_format ? delete_file.file_format : data_file_format;
    switch (format) {
    case THdfsFileFormat::PARQUET:
        return build_parquet(delete_file);
    case THdfsFileFormat::ORC:
        return build_orc(delete_file);
    default:
        return Status::NotSupported(
                strings::Substitute("Unsupported iceberg position delete file format: $0", static_cast<int>(format)));
    }
}

SlotDescriptor IcebergDeleteFileMeta::gen_slot_helper(const IcebergColumnMeta& meta) {
    TSlotDescriptor desc;
    desc.__set_id(meta.id);
    desc.__set_parent(-1);
    TTypeNode type_node;
    type_node.__set_type(TTypeNodeType::SCALAR);
    type_node.__set_scalar_type({});
    type_node.scalar_type.__set_type(meta.type);
    type_node.scalar_type.__set_len(-1);
    desc.__set_slotType({});
    desc.slotType.__set_types({type_node});
    desc.__set_colName(meta.col_name);
    desc.__set_slotIdx(meta.id);
    desc.__set_isMaterialized(true);
    desc.__set_isNullable(true);

    return {desc};
}

struct IcebergDeleteBuilder::PositionDeleteIoStats {
    int64_t app_io_ns = 0;
    int64_t app_io_count = 0;
    int64_t app_bytes_read = 0;
    int64_t fs_io_ns = 0;
    int64_t fs_io_count = 0;
    int64_t fs_bytes_read = 0;
    int64_t shared_io_count = 0;
    int64_t shared_io_bytes = 0;
    int64_t shared_align_io_bytes = 0;
    int64_t shared_io_timer = 0;
    int64_t direct_io_count = 0;
    int64_t direct_io_bytes = 0;
    int64_t direct_io_timer = 0;
    bool has_cache = false;
    CacheInputStream::Stats cache;
};

IcebergDeleteBuilder::IcebergDeleteBuilder(IcebergDeleteBuilderContext ctx)
        : _ctx(std::move(ctx)), _deletion_bitmap(std::make_shared<DeletionBitmap>(roaring64_bitmap_create())) {}

IcebergDeleteBuilder::~IcebergDeleteBuilder() {
    if (_position_delete_io != nullptr && _ctx.runtime_profile != nullptr) {
        update_delete_file_io_counter(_ctx.runtime_profile, *_position_delete_io);
    }
}

void IcebergDeleteBuilder::accumulate_position_delete_io(
        const FormatScannerStats& app_stats, const FormatScannerStats& fs_stats,
        const std::shared_ptr<CacheInputStream>& cache_input_stream,
        const std::shared_ptr<SharedBufferedInputStream>& shared_buffered_input_stream) const {
    if (_position_delete_io == nullptr) {
        _position_delete_io = std::make_unique<PositionDeleteIoStats>();
    }
    PositionDeleteIoStats& io = *_position_delete_io;
    io.app_io_ns += app_stats.io_ns;
    io.app_io_count += app_stats.io_count;
    io.app_bytes_read += app_stats.bytes_read;
    io.fs_io_ns += fs_stats.io_ns;
    io.fs_io_count += fs_stats.io_count;
    io.fs_bytes_read += fs_stats.bytes_read;
    io.shared_io_count += shared_buffered_input_stream->shared_io_count();
    io.shared_io_bytes += shared_buffered_input_stream->shared_io_bytes();
    io.shared_align_io_bytes += shared_buffered_input_stream->shared_align_io_bytes();
    io.shared_io_timer += shared_buffered_input_stream->shared_io_timer();
    io.direct_io_count += shared_buffered_input_stream->direct_io_count();
    io.direct_io_bytes += shared_buffered_input_stream->direct_io_bytes();
    io.direct_io_timer += shared_buffered_input_stream->direct_io_timer();
    if (cache_input_stream) {
        io.has_cache = true;
        const CacheInputStream::Stats& stats = cache_input_stream->stats();
        io.cache.read_block_cache_count += stats.read_block_cache_count;
        io.cache.read_block_cache_bytes += stats.read_block_cache_bytes;
        io.cache.read_mem_cache_bytes += stats.read_mem_cache_bytes;
        io.cache.read_disk_cache_bytes += stats.read_disk_cache_bytes;
        io.cache.read_block_cache_ns += stats.read_block_cache_ns;
        io.cache.skip_read_cache_count += stats.skip_read_cache_count;
        io.cache.skip_read_cache_bytes += stats.skip_read_cache_bytes;
        io.cache.read_peer_cache_bytes += stats.read_peer_cache_bytes;
        io.cache.read_peer_cache_count += stats.read_peer_cache_count;
        io.cache.read_peer_cache_ns += stats.read_peer_cache_ns;
        io.cache.skip_read_peer_cache_count += stats.skip_read_peer_cache_count;
        io.cache.skip_read_peer_cache_bytes += stats.skip_read_peer_cache_bytes;
        io.cache.write_block_cache_count += stats.write_block_cache_count;
        io.cache.write_block_cache_bytes += stats.write_block_cache_bytes;
        io.cache.write_block_cache_ns += stats.write_block_cache_ns;
        io.cache.write_cache_fail_count += stats.write_cache_fail_count;
        io.cache.write_cache_fail_bytes += stats.write_cache_fail_bytes;
        io.cache.read_block_buffer_count += stats.read_block_buffer_count;
        io.cache.read_block_buffer_bytes += stats.read_block_buffer_bytes;
    }
}

void IcebergDeleteBuilder::update_delete_file_io_counter(RuntimeProfile* parent_profile,
                                                         const PositionDeleteIoStats& io) {
    const std::string ICEBERG_TIMER = "ICEBERG_V2_MOR";
    ADD_COUNTER(parent_profile, ICEBERG_TIMER, TUnit::NONE);
    {
        static const char* prefix = "MOR_InputStream";
        ADD_CHILD_COUNTER(parent_profile, prefix, TUnit::NONE, ICEBERG_TIMER);

        RuntimeProfile::Counter* app_io_bytes_read_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_AppIOBytesRead", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* app_io_timer = ADD_CHILD_TIMER(parent_profile, "MOR_AppIOTime", prefix);
        RuntimeProfile::Counter* app_io_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_AppIOCounter", TUnit::UNIT, prefix);

        RuntimeProfile::Counter* fs_bytes_read_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_FSIOBytesRead", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* fs_io_timer = ADD_CHILD_TIMER(parent_profile, "MOR_FSIOTime", prefix);
        RuntimeProfile::Counter* fs_io_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_FSIOCounter", TUnit::UNIT, prefix);

        COUNTER_UPDATE(app_io_timer, io.app_io_ns);
        COUNTER_UPDATE(app_io_counter, io.app_io_count);
        COUNTER_UPDATE(app_io_bytes_read_counter, io.app_bytes_read);
        COUNTER_UPDATE(fs_bytes_read_counter, io.fs_bytes_read);
        COUNTER_UPDATE(fs_io_timer, io.fs_io_ns);
        COUNTER_UPDATE(fs_io_counter, io.fs_io_count);
    }

    {
        static const char* prefix = "MOR_SharedBuffered";
        ADD_CHILD_COUNTER(parent_profile, prefix, TUnit::NONE, ICEBERG_TIMER);
        RuntimeProfile::Counter* shared_buffered_shared_io_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_SharedIOBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* shared_buffered_shared_align_io_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_SharedAlignIOBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* shared_buffered_shared_io_count =
                ADD_CHILD_COUNTER(parent_profile, "MOR_SharedIOCount", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* shared_buffered_shared_io_timer =
                ADD_CHILD_TIMER(parent_profile, "SharedIOTime", prefix);
        RuntimeProfile::Counter* shared_buffered_direct_io_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DirectIOBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* shared_buffered_direct_io_count =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DirectIOCount", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* shared_buffered_direct_io_timer =
                ADD_CHILD_TIMER(parent_profile, "MOR_DirectIOTime", prefix);

        COUNTER_UPDATE(shared_buffered_shared_io_count, io.shared_io_count);
        COUNTER_UPDATE(shared_buffered_shared_io_bytes, io.shared_io_bytes);
        COUNTER_UPDATE(shared_buffered_shared_align_io_bytes, io.shared_align_io_bytes);
        COUNTER_UPDATE(shared_buffered_shared_io_timer, io.shared_io_timer);
        COUNTER_UPDATE(shared_buffered_direct_io_count, io.direct_io_count);
        COUNTER_UPDATE(shared_buffered_direct_io_bytes, io.direct_io_bytes);
        COUNTER_UPDATE(shared_buffered_direct_io_timer, io.direct_io_timer);
    }

    if (io.has_cache) {
        static const char* prefix = "MOR_DataCache";
        ADD_CHILD_COUNTER(parent_profile, prefix, TUnit::NONE, ICEBERG_TIMER);
        RuntimeProfile::Counter* datacache_read_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_read_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* datacache_read_mem_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadMemBytes", TUnit::BYTES, "MOR_DataCacheReadBytes");
        RuntimeProfile::Counter* datacache_read_disk_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadDiskBytes", TUnit::BYTES, "MOR_DataCacheReadBytes");
        RuntimeProfile::Counter* datacache_skip_read_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheSkipReadCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_skip_read_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheSkipReadBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* datacache_read_timer =
                ADD_CHILD_TIMER(parent_profile, "MOR_DataCacheReadTimer", prefix);
        RuntimeProfile::Counter* datacache_read_peer_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadPeerCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_read_peer_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadPeerBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* datacache_read_peer_timer =
                ADD_CHILD_TIMER(parent_profile, "MOR_DataCacheReadPeerTimer", prefix);
        RuntimeProfile::Counter* datacache_skip_read_peer_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheSkipReadPeerCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_skip_read_peer_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheSkipReadPeerBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* datacache_write_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheWriteCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_write_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheWriteBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* datacache_write_timer =
                ADD_CHILD_TIMER(parent_profile, "MOR_DataCacheWriteTimer", prefix);
        RuntimeProfile::Counter* datacache_write_fail_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheWriteFailCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_write_fail_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheWriteFailBytes", TUnit::BYTES, prefix);
        RuntimeProfile::Counter* datacache_read_block_buffer_counter =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadBlockBufferCounter", TUnit::UNIT, prefix);
        RuntimeProfile::Counter* datacache_read_block_buffer_bytes =
                ADD_CHILD_COUNTER(parent_profile, "MOR_DataCacheReadBlockBufferBytes", TUnit::BYTES, prefix);

        const CacheInputStream::Stats& stats = io.cache;
        COUNTER_UPDATE(datacache_read_counter, stats.read_block_cache_count);
        COUNTER_UPDATE(datacache_read_bytes, stats.read_block_cache_bytes);
        COUNTER_UPDATE(datacache_read_mem_bytes, stats.read_mem_cache_bytes);
        COUNTER_UPDATE(datacache_read_disk_bytes, stats.read_disk_cache_bytes);
        COUNTER_UPDATE(datacache_read_timer, stats.read_block_cache_ns);
        COUNTER_UPDATE(datacache_skip_read_counter, stats.skip_read_cache_count);
        COUNTER_UPDATE(datacache_skip_read_bytes, stats.skip_read_cache_bytes);
        COUNTER_UPDATE(datacache_read_peer_bytes, stats.read_peer_cache_bytes);
        COUNTER_UPDATE(datacache_read_peer_counter, stats.read_peer_cache_count);
        COUNTER_UPDATE(datacache_read_peer_timer, stats.read_peer_cache_ns);
        COUNTER_UPDATE(datacache_skip_read_peer_counter, stats.skip_read_peer_cache_count);
        COUNTER_UPDATE(datacache_skip_read_peer_bytes, stats.skip_read_peer_cache_bytes);
        COUNTER_UPDATE(datacache_write_counter, stats.write_block_cache_count);
        COUNTER_UPDATE(datacache_write_bytes, stats.write_block_cache_bytes);
        COUNTER_UPDATE(datacache_write_timer, stats.write_block_cache_ns);
        COUNTER_UPDATE(datacache_write_fail_counter, stats.write_cache_fail_count);
        COUNTER_UPDATE(datacache_write_fail_bytes, stats.write_cache_fail_bytes);
        COUNTER_UPDATE(datacache_read_block_buffer_counter, stats.read_block_buffer_count);
        COUNTER_UPDATE(datacache_read_block_buffer_bytes, stats.read_block_buffer_bytes);
    }
}

SlotDescriptor& IcebergDeleteFileMeta::get_delete_file_path_slot() {
    static SlotDescriptor k_delete_file_path_slot = gen_slot_helper(k_delete_file_path);

    return k_delete_file_path_slot;
}

SlotDescriptor& IcebergDeleteFileMeta::get_delete_file_pos_slot() {
    static SlotDescriptor k_delete_file_pos_slot = gen_slot_helper(k_delete_file_pos);

    return k_delete_file_pos_slot;
}
} // namespace starrocks::formats
