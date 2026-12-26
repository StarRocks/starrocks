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

#include "compute_env/spill/serde.h"

#include <cstring>

#include "base/container/raw_container.h"
#include "base/utility/alignment.h"
#include "column/serde/column_array_serde.h"
#include "common/config_exec_flow_fwd.h"
#include "common/statusor.h"
#include "compute_env/spill/options.h"
#include "compute_env/spill/spiller.h"
#include "gen_cpp/types.pb.h"
#include "gutil/port.h"
#include "runtime/runtime_state.h"
#include "runtime/serde/chunk_encode_context.h"

namespace starrocks::spill {

class ColumnarSerde : public Serde {
public:
    ColumnarSerde(Spiller* parent, ChunkBuilder chunk_builder)
            : Serde(parent), _chunk_builder(std::move(chunk_builder)) {}
    ~ColumnarSerde() override = default;

    Status prepare() override {
        RACE_DETECT(detect_prepare);
        if (_encode_context == nullptr) {
            auto column_number = _parent->chunk_builder().column_number();
            auto encode_level = _parent->options().encode_level;
            _encode_context = serde::EncodeContext::get_encode_context_shared_ptr(column_number, encode_level);
        }
        return Status::OK();
    }

    StatusOr<ChunkUniquePtr> deserialize(SerdeContext& ctx, BlockReader* reader) override;
    Status serialize(RuntimeState* state, SerdeContext& ctx, const ChunkPtr& chunk,
                     const SpillOutputDataStreamPtr& output, bool aligned) override;

private:
    // data format
    // header|encode levels|attachment...
    // header:
    // i32 sequence_id|i64 attachment size
    static constexpr int32_t SEQUENCE_OFFSET = 0;
    static constexpr int32_t ATTACHMENT_SIZE_OFFSET = SEQUENCE_OFFSET + sizeof(int32_t);
    static constexpr int32_t HEADER_SIZE = ATTACHMENT_SIZE_OFFSET + sizeof(int64_t);
    static constexpr int32_t SEQUENCE_MAGIC_ID = 0xface;

    size_t _max_serialized_size(const ChunkPtr& chunk, const std::vector<uint32_t>& encode_levels) const;

    inline std::vector<uint32_t> _get_encode_levels() {
        DCHECK(_encode_context != nullptr);
        std::shared_lock l(_mutex);
        return _encode_context->get_encode_levels();
    }

    inline void _update_encode_stats(const std::vector<std::pair<uint64_t, uint64_t>>& column_stats) {
        DCHECK(_encode_context != nullptr);
        std::unique_lock l(_mutex);
        for (size_t i = 0; i < column_stats.size(); i++) {
            _encode_context->update(i, column_stats[i].first, column_stats[i].second);
        }
        _encode_context->adjust_encode_levels();
    }

    ChunkBuilder _chunk_builder;
    // assuming that the chunks processed by the same Spiller are similar,
    // so we maintain a context for each ColumnarSerde, which may be accessed by multiple threads.
    // here a std::shared_mutex is used to ensure concurrency safety.
    std::shared_mutex _mutex;
    std::shared_ptr<serde::EncodeContext> _encode_context;
    DECLARE_RACE_DETECTOR(detect_prepare)
};

size_t ColumnarSerde::_max_serialized_size(const ChunkPtr& chunk, const std::vector<uint32_t>& encode_levels) const {
    size_t total_size = 0;
    const auto& columns = chunk->columns();
    for (size_t i = 0; i < columns.size(); i++) {
        total_size += serde::ColumnArraySerde::max_serialized_size(*columns[i], encode_levels[i]);
    }
    return total_size;
}

Status ColumnarSerde::serialize(RuntimeState* state, SerdeContext& ctx, const ChunkPtr& chunk,
                                const SpillOutputDataStreamPtr& output, bool aligned) {
    // Defense in depth: prepare() must have created the encode context before any serialize()
    // call. Return an error instead of dereferencing a null context in _get_encode_levels()
    // (which would crash the process), mirroring the existing null guard in _max_serialized_size().
    if (_encode_context == nullptr) {
        return Status::InternalError("ColumnarSerde::serialize() called before prepare(): encode context is null");
    }
    raw::RawStringPage& serialize_buffer = ctx.serialize_buffer;
    {
        SCOPED_TIMER(_parent->metrics().serialize_timer);
        size_t ALIGNED_SIZE = 1;
        if (aligned) {
            ALIGNED_SIZE = AlignedBuffer::kPageSize;
        }
        ctx.serialize_buffer.clear();
        const auto& columns = chunk->columns();
        // header|attachment...
        // i32 sequence_id|i64 chunk size|encode level|attachment(column data)...
        char header_buffer[HEADER_SIZE];
        UNALIGNED_STORE32(header_buffer + SEQUENCE_OFFSET, SEQUENCE_MAGIC_ID);

        // Acquire a single consistent encode_levels snapshot under shared_lock so
        // buffer sizing and column serialization use the exact same levels.
        auto encode_levels = _get_encode_levels();
        if (UNLIKELY(encode_levels.size() != columns.size())) {
            return Status::InternalError(fmt::format("encode levels size mismatch {} vs chunk columns {}",
                                                     encode_levels.size(), columns.size()));
        }

        size_t encode_level_sizes = columns.size() * sizeof(uint32_t);
        size_t max_serialized_size = _max_serialized_size(chunk, encode_levels);
        ctx.serialize_buffer.resize(ALIGN_UP(HEADER_SIZE + encode_level_sizes + max_serialized_size, ALIGNED_SIZE));
        uint8_t* buf = reinterpret_cast<uint8_t*>(serialize_buffer.data());
        const uint8_t* head = buf;

        {
            buf = buf + HEADER_SIZE;
            for (auto encode_level : encode_levels) {
                UNALIGNED_STORE32(buf, encode_level);
                buf += sizeof(uint32_t);
            }
        }

        // used to record raw_bytes and encoded_bytes for each column
        std::vector<std::pair<uint64_t, uint64_t>> column_stats;
        column_stats.reserve(columns.size());
        // serialize to io buffer
        int padding_size = 0;
        if (UNLIKELY(config::pipeline_enable_large_column_checker)) {
            if (chunk->has_capacity_limit_reached()) {
                return Status::CapacityLimitExceed(fmt::format("Large column detected in spill serialize phase "));
            }
        }
        for (size_t i = 0; i < columns.size(); i++) {
            uint8_t* begin = buf;
            ASSIGN_OR_RETURN(buf, serde::ColumnArraySerde::serialize(*columns[i], buf, false, encode_levels[i]));
            column_stats.emplace_back(columns[i]->byte_size(), buf - begin);
            if (serde::EncodeContext::enable_encode_integer(encode_levels[i])) {
                padding_size = serde::EncodeContext::STREAMVBYTE_PADDING_SIZE;
            }
        }
        _update_encode_stats(column_stats);
        // total serialized size
        size_t content_length = buf - head;
        auto align_size = ALIGN_UP(content_length + padding_size, ALIGNED_SIZE);
        serialize_buffer.resize(align_size);
        UNALIGNED_STORE64(header_buffer + ATTACHMENT_SIZE_OFFSET, align_size - HEADER_SIZE);
        memcpy(serialize_buffer.data(), header_buffer, HEADER_SIZE);
    }
    size_t written_bytes = serialize_buffer.size();
    RETURN_IF_ERROR(
            output->append(state, {Slice(serialize_buffer.data(), written_bytes)}, written_bytes, chunk->num_rows()));
    return Status::OK();
}

StatusOr<ChunkUniquePtr> ColumnarSerde::deserialize(SerdeContext& ctx, BlockReader* reader) {
    char header_buffer[HEADER_SIZE];
    RETURN_IF_ERROR(reader->read_fully(header_buffer, HEADER_SIZE));

    int32_t sequence_id = UNALIGNED_LOAD32(header_buffer + SEQUENCE_OFFSET);
    size_t attachment_size = UNALIGNED_LOAD64(header_buffer + ATTACHMENT_SIZE_OFFSET);
    if (sequence_id != SEQUENCE_MAGIC_ID) {
        return Status::InternalError(fmt::format("sequence id mismatch {} vs {}", sequence_id, SEQUENCE_MAGIC_ID));
    }

    auto chunk = _chunk_builder();
    auto& columns = chunk->columns();
    const size_t encode_levels_size = columns.size() * sizeof(uint32_t);
    if (UNLIKELY(attachment_size < encode_levels_size)) {
        return Status::InternalError(
                fmt::format("invalid spill attachment size {} is smaller than encode levels header size {}",
                            attachment_size, encode_levels_size));
    }

    auto& serialize_buffer = ctx.serialize_buffer;
    serialize_buffer.resize(attachment_size);

    auto buf = reinterpret_cast<uint8_t*>(serialize_buffer.data());
    const auto* end = buf + serialize_buffer.size();
    {
        auto st = reader->read_fully(buf, attachment_size);
        RETURN_IF(st.is_end_of_file(), Status::InternalError("not found enough data in block"));
        RETURN_IF_ERROR(st);
    }

    const uint32_t* encode_levels = nullptr;
    const uint8_t* read_cursor = buf;
    encode_levels = reinterpret_cast<uint32_t*>(serialize_buffer.data());

    read_cursor += columns.size() * sizeof(uint32_t);
    SCOPED_TIMER(_parent->metrics().deserialize_timer);
    for (size_t i = 0; i < columns.size(); i++) {
        ASSIGN_OR_RETURN(read_cursor,
                         serde::ColumnArraySerde::deserialize(read_cursor, end, columns[i]->as_mutable_raw_ptr(), false,
                                                              encode_levels[i]));
    }

    TRACE_SPILL_LOG << "deserialize chunk from block: " << reader->debug_string()
                    << ", encoded size: " << attachment_size << ", original size: " << chunk->bytes_usage();
    return chunk;
}

StatusOr<SerdePtr> Serde::create_serde(Spiller* parent) {
    return std::make_shared<ColumnarSerde>(parent, parent->chunk_builder());
}
} // namespace starrocks::spill
