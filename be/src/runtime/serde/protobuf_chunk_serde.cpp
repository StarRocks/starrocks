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

#include "runtime/serde/protobuf_chunk_serde.h"

#include <utility>

#include "base/coding.h"
#include "base/container/raw_container.h"
#include "column/chunk_extra_data.h"
#include "column/column_helper.h"
#include "column/serde/column_array_serde.h"
#include "common/statusor.h"
#include "gutil/strings/substitute.h"
#include "runtime/chunk_helper.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"

namespace starrocks::serde {

static int64_t extra_columns_max_serialized_size(const ChunkExtraColumnsData& extra_data) {
    int64_t serialized_size = 0;
    for (auto& column : extra_data.columns()) {
        serialized_size += ColumnArraySerde::max_serialized_size(*column, 0);
    }
    return serialized_size;
}

static StatusOr<uint8_t*> serialize_extra_columns(const ChunkExtraColumnsData& extra_data, uint8_t* buff) {
    for (auto& column : extra_data.columns()) {
        ASSIGN_OR_RETURN(buff, ColumnArraySerde::serialize(*column, buff));
    }
    return buff;
}

int64_t ProtobufChunkSerde::max_serialized_size(const Chunk& chunk, const std::shared_ptr<EncodeContext>& context,
                                                bool all_null_negotiated) {
    int64_t serialized_size = 8; // 4 bytes version plus 4 bytes row number

    if (context == nullptr) {
        for (const auto& column : chunk.columns()) {
            serialized_size += ColumnArraySerde::max_serialized_size(*column);
        }
    } else {
        for (auto i = 0; i < chunk.columns().size(); ++i) {
            serialized_size += ColumnArraySerde::max_serialized_size(
                    *chunk.columns()[i], wire_encode_level(context->get_encode_level(i), all_null_negotiated));
        }
    }
    return serialized_size;
}

StatusOr<ChunkPB> ProtobufChunkSerde::serialize(const Chunk& chunk, const std::shared_ptr<EncodeContext>& context,
                                                bool all_null_negotiated) {
    StatusOr<ChunkPB> res = serialize_without_meta(chunk, context, all_null_negotiated);
    if (!res.ok()) return res.status();

    const auto& slot_id_to_index = chunk.get_slot_id_to_index_map();
    const auto& columns = chunk.columns();

    res->mutable_slot_id_map()->Reserve(static_cast<int>(slot_id_to_index.size()) * 2);
    for (const auto& kv : slot_id_to_index) {
        res->mutable_slot_id_map()->Add(kv.first);
        res->mutable_slot_id_map()->Add(static_cast<int>(kv.second));
    }

    res->mutable_is_nulls()->Reserve(static_cast<int>(columns.size()));
    for (const auto& column : columns) {
        res->mutable_is_nulls()->Add(column->is_nullable());
    }

    res->mutable_is_consts()->Reserve(static_cast<int>(columns.size()));
    for (const auto& column : columns) {
        res->mutable_is_consts()->Add(column->is_constant());
    }

    DCHECK_EQ(columns.size(), slot_id_to_index.size());

    // serialize extra meta
    auto* chunk_extra_data =
            chunk.get_extra_data() ? dynamic_cast<ChunkExtraColumnsData*>(chunk.get_extra_data().get()) : nullptr;
    if (chunk_extra_data) {
        auto extra_data_metas = chunk_extra_data->chunk_data_metas();
        res->mutable_extra_data_metas()->Reserve(extra_data_metas.size());
        for (auto& data_meta : extra_data_metas) {
            auto* extra_data_meta_pb = res->add_extra_data_metas();
            *(extra_data_meta_pb->mutable_type_desc()) = data_meta.type.to_protobuf();
            extra_data_meta_pb->set_is_const(data_meta.is_const);
            extra_data_meta_pb->set_is_null(data_meta.is_null);
        }
    }
    return res;
}

StatusOr<ChunkPB> ProtobufChunkSerde::serialize_without_meta(const Chunk& chunk,
                                                             const std::shared_ptr<EncodeContext>& context,
                                                             bool all_null_negotiated) {
    ChunkPB chunk_pb;
    chunk_pb.set_compress_type(CompressionTypePB::NO_COMPRESSION);

    std::string* serialized_data = chunk_pb.mutable_data();
    auto max_serialized_size = ProtobufChunkSerde::max_serialized_size(chunk, context, all_null_negotiated);
    auto* chunk_extra_data =
            chunk.get_extra_data() ? dynamic_cast<ChunkExtraColumnsData*>(chunk.get_extra_data().get()) : nullptr;
    if (chunk_extra_data) {
        max_serialized_size += extra_columns_max_serialized_size(*chunk_extra_data);
    }
    raw::stl_string_resize_uninitialized(serialized_data, max_serialized_size);
    auto* buff = reinterpret_cast<uint8_t*>(serialized_data->data());
    encode_fixed32_le(buff + 0, 1);
    encode_fixed32_le(buff + 4, chunk.num_rows());
    buff = buff + 8;

    int padding_size = 0; // as streamvbyte may read up to 16 extra bytes from the input.
    if (context == nullptr) {
        for (auto i = 0; i < chunk.columns().size(); ++i) {
            ASSIGN_OR_RETURN(buff, ColumnArraySerde::serialize(*chunk.columns()[i], buff));
        }
    } else {
        using Serd = ColumnArraySerde;
        for (auto i = 0; i < chunk.columns().size(); ++i) {
            auto buff_begin = buff;
            const auto encode_level = wire_encode_level(context->get_encode_level(i), all_null_negotiated);
            ASSIGN_OR_RETURN(buff, Serd::serialize(*chunk.columns()[i], buff, false, encode_level));
            context->update(i, chunk.columns()[i]->byte_size(), buff - buff_begin);
            if (EncodeContext::enable_encode_integer(encode_level)) { // may be use streamvbyte
                padding_size = context->STREAMVBYTE_PADDING_SIZE;
            }
        }
    }

    // do serialize extra data
    if (chunk_extra_data) {
        ASSIGN_OR_RETURN(buff, serialize_extra_columns(*chunk_extra_data, buff));
    }
    chunk_pb.set_serialized_size(buff - reinterpret_cast<const uint8_t*>(serialized_data->data()));
    serialized_data->resize(chunk_pb.serialized_size() + padding_size);
    chunk_pb.set_uncompressed_size(serialized_data->size());
    if (context) {
        VLOG_ROW << "pb serialize data, memory bytes = " << chunk.bytes_usage()
                 << " serialized size = " << chunk_pb.serialized_size()
                 << " uncompressed size = " << chunk_pb.uncompressed_size()
                 << " serialize ratio = " << chunk_pb.serialized_size() * 1.0 / chunk.bytes_usage();
    }
    return std::move(chunk_pb);
}

StatusOr<Chunk> ProtobufChunkSerde::deserialize(const RecordDescriptor& record_desc, const ChunkPB& chunk_pb,
                                                const int encode_level) {
    auto res = build_protobuf_chunk_meta(record_desc, chunk_pb);
    if (!res.ok()) {
        return res.status();
    }
    if (!chunk_pb.has_data()) {
        return Status::InvalidArgument("not data in ChunkPB");
    }
    int64_t deserialized_size = 0;
    ProtobufChunkDeserializer deserializer(*res, &chunk_pb, encode_level);
    StatusOr<Chunk> chunk = Status::OK();
    TRY_CATCH_BAD_ALLOC(chunk = deserializer.deserialize(chunk_pb.data(), &deserialized_size));
    if (!chunk.ok()) return chunk;

    // The logic is a bit confusing here.
    // `chunk_pb.data().size()` and `expected` are both "estimated" serialized size. it could be larger than real
    // serialized size.
    // `serialized_size` and `deserialized_size` are both "real" serialized size. it's exactly how much bytes are
    // written into buffer. For some object column types like bitmap/hll/percentile, "estimated" and "real" are not
    // always the same. And for bitmap, sometimes `chunk_pb.data().size()` and `expected` are different. So to fix
    // that problem, we fallback to compare "real" serialized size.
    // We compare "real" serialized size first. It may fails because of backward compatibility. For old version of BE,
    // there is no "serialized_size" this field(which means the value is zero), and we fallback to compare "estimated"
    // serialized size. And for new version of BE, the "real" serialized size always matches, and we can save the cost
    // of calling `ProtobufChunkSerde::max_serialized_size()`.
    if (UNLIKELY(deserialized_size != chunk_pb.serialized_size())) {
        size_t expected = ProtobufChunkSerde::max_serialized_size(*chunk);
        // if encode_level != 0, chunk_pb.data().size() is usually not equal to expected.
        if (encode_level == 0 && UNLIKELY(chunk_pb.data().size() != expected)) {
            return Status::InternalError(strings::Substitute(
                    "deserialize chunk data failed. len: $0, expected: $1, ser_size: $2, deser_size: $3",
                    chunk_pb.data().size(), expected, chunk_pb.serialized_size(), deserialized_size));
        }
    }
    return chunk;
}

StatusOr<Chunk> ProtobufChunkSerde::deserialize_with_schema(const Schema& schema, std::string_view buff) {
    const auto* cur = reinterpret_cast<const uint8_t*>(buff.data());
    const auto* end = cur + buff.size();

    uint32_t version = decode_fixed32_le(cur);
    if (version != 1) {
        return Status::Corruption("invalid version");
    }
    cur += 4;

    uint32_t rows = decode_fixed32_le(cur);
    cur += 4;

    ASSIGN_OR_RETURN(auto chunk, RuntimeChunkHelper::new_chunk_checked(schema, rows));
    for (auto& column : chunk->columns()) {
        ASSIGN_OR_RETURN(cur, ColumnArraySerde::deserialize(cur, end, column->as_mutable_raw_ptr()));
    }
    return Chunk(std::move(*chunk));
}

static SlotId get_slot_id_by_index(const Chunk::SlotHashMap& slot_id_to_index, int target_index) {
    for (const auto& [slot_id, index] : slot_id_to_index) {
        if (index == target_index) {
            return slot_id;
        }
    }
    return -1;
}

StatusOr<Chunk> ProtobufChunkDeserializer::deserialize(std::string_view buff, int64_t* deserialized_bytes) {
    const auto* cur = reinterpret_cast<const uint8_t*>(buff.data());
    const auto* end = cur + buff.size();

    uint32_t version = decode_fixed32_le(cur);
    if (version != 1) {
        return Status::Corruption(fmt::format("invalid version: {}", version));
    }
    cur += 4;

    uint32_t rows = decode_fixed32_le(cur);
    cur += 4;

    Columns columns;
    columns.resize(_meta.slot_id_to_index.size());
    for (size_t i = 0, sz = _meta.is_nulls.size(); i < sz; ++i) {
        columns[i] = ColumnHelper::create_column(_meta.types[i], _meta.is_nulls[i], _meta.is_consts[i], rows);
    }

    if (_encode_level.empty()) {
        for (auto& column : columns) {
            ASSIGN_OR_RETURN(cur, ColumnArraySerde::deserialize(cur, end, column->as_mutable_raw_ptr()));
        }
    } else {
        DCHECK(_encode_level.size() == columns.size());
        for (auto i = 0; i < columns.size(); ++i) {
            ASSIGN_OR_RETURN(cur, ColumnArraySerde::deserialize(cur, end, columns[i]->as_mutable_raw_ptr(), false,
                                                                _encode_level[i]));
        }
    }

    for (int i = 0; i < columns.size(); ++i) {
        size_t col_num_rows = columns[i]->size();
        if (col_num_rows != rows) {
            SlotId slot_id = get_slot_id_by_index(_meta.slot_id_to_index, i);
            return Status::Corruption(
                    fmt::format("Internal error. Detail: deserialize chunk data failed. column slot id: {}, column row "
                                "count: {}, expected row count: {}. There is probably a bug here.",
                                slot_id, col_num_rows, rows));
        }
    }

    // deserialize extra data
    ChunkExtraDataPtr chunk_extra_data;
    if (!_meta.extra_data_metas.empty()) {
        Columns extra_columns;
        extra_columns.resize(_meta.extra_data_metas.size());
        for (size_t i = 0, sz = _meta.extra_data_metas.size(); i < sz; ++i) {
            auto extra_meta = _meta.extra_data_metas[i];
            extra_columns[i] =
                    ColumnHelper::create_column(extra_meta.type, extra_meta.is_null, extra_meta.is_const, rows);
        }
        for (auto& column : extra_columns) {
            ASSIGN_OR_RETURN(cur, ColumnArraySerde::deserialize(cur, end, column->as_mutable_raw_ptr()));
        }
        for (int i = 0; i < extra_columns.size(); ++i) {
            size_t col_num_rows = extra_columns[i]->size();
            if (col_num_rows != rows) {
                return Status::Corruption(
                        fmt::format("Internal error. Detail: deserialize chunk data failed. extra column index: {}, "
                                    "column row count: {}, expected "
                                    "row count: {}. There is probably a bug here.",
                                    i, col_num_rows, rows));
            }
        }
        chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(_meta.extra_data_metas, std::move(extra_columns));
    }

    if (deserialized_bytes != nullptr) *deserialized_bytes = cur - reinterpret_cast<const uint8_t*>(buff.data());
    Chunk chunk(std::move(columns), _meta.slot_id_to_index, std::move(chunk_extra_data));
    // The row-count loop above only sees Column::size(), which for a complex column is derived from its
    // offsets or its first field, so a nested child the sender never materialized slips through it. This
    // is the constructor that skips the check the other Chunk constructors run; do it here instead.
    DCHECK_CHUNK(&chunk);
    return chunk;
}

StatusOr<ProtobufChunkMeta> build_protobuf_chunk_meta(const RecordDescriptor& record_desc, const ChunkPB& chunk_pb) {
    ProtobufChunkMeta chunk_meta;
    if (UNLIKELY(chunk_pb.is_nulls().empty() || chunk_pb.slot_id_map().empty())) {
        return Status::InternalError("chunk_pb _meta could not be empty");
    }

    for (int i = 0; i < chunk_pb.slot_id_map().size(); i += 2) {
        chunk_meta.slot_id_to_index[chunk_pb.slot_id_map()[i]] = chunk_pb.slot_id_map()[i + 1];
    }

    chunk_meta.is_nulls.resize(chunk_pb.is_nulls().size());
    for (int i = 0; i < chunk_pb.is_nulls().size(); ++i) {
        chunk_meta.is_nulls[i] = chunk_pb.is_nulls()[i];
    }
    chunk_meta.is_consts.resize(chunk_pb.is_nulls().size(), false);

    size_t column_index = 0;
    chunk_meta.types.resize(chunk_pb.is_nulls().size());
    for (const auto& kv : chunk_meta.slot_id_to_index) {
        for (const auto* slot : record_desc.slots()) {
            if (kv.first == slot->id()) {
                chunk_meta.types[kv.second] = slot->type();
                ++column_index;
                break;
            }
        }
    }

    if (UNLIKELY(column_index != chunk_meta.is_nulls.size())) {
        return Status::InternalError("build chunk_meta error");
    }
    return std::move(chunk_meta);
}

StatusOr<ProtobufChunkMeta> build_protobuf_chunk_meta(const std::unordered_map<SlotId, TypeDescriptor>& slot_types,
                                                      const ChunkPB& chunk_pb) {
    const int num_columns = chunk_pb.is_nulls_size();
    if (UNLIKELY(num_columns == 0 || chunk_pb.slot_id_map_size() != 2 * num_columns)) {
        return Status::InternalError(fmt::format("chunk meta has {} columns but {} slot map entries", num_columns,
                                                 chunk_pb.slot_id_map_size()));
    }
    ProtobufChunkMeta chunk_meta;
    chunk_meta.types.resize(num_columns);
    chunk_meta.is_nulls.resize(num_columns);
    chunk_meta.is_consts.resize(num_columns, false);
    std::vector<uint8_t> mapped(num_columns, 0);
    for (int i = 0; i < chunk_pb.slot_id_map_size(); i += 2) {
        const SlotId slot_id = chunk_pb.slot_id_map(i);
        const int index = chunk_pb.slot_id_map(i + 1);
        if (UNLIKELY(index < 0 || index >= num_columns || mapped[index])) {
            return Status::InternalError(
                    fmt::format("chunk meta maps slot {} to column {} of {} columns, or twice to one column", slot_id,
                                index, num_columns));
        }
        auto it = slot_types.find(slot_id);
        if (UNLIKELY(it == slot_types.end())) {
            return Status::InternalError(fmt::format("chunk meta has slot {}, which the load does not have", slot_id));
        }
        mapped[index] = 1;
        chunk_meta.slot_id_to_index[slot_id] = index;
        chunk_meta.types[index] = it->second;
    }
    if (UNLIKELY(chunk_meta.slot_id_to_index.size() != static_cast<size_t>(num_columns))) {
        return Status::InternalError("chunk meta maps one slot to two columns");
    }
    for (int i = 0; i < num_columns; ++i) {
        chunk_meta.is_nulls[i] = chunk_pb.is_nulls(i);
    }
    return std::move(chunk_meta);
}

} // namespace starrocks::serde
