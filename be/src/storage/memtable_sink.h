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

#include <memory>

#include "common/status.h"

namespace starrocks {
class SegmentPB;
}

namespace starrocks {

class Chunk;
class Column;
class TabletSchema;

// MemTableSink defines the interface for flushing memtable data to persistent storage
class MemTableSink {
public:
    virtual ~MemTableSink() = default;

    // Let sinks account for a successful flush with no result chunk in slot order.
    virtual void on_empty_flush(int64_t slot_idx) {}

    // Flush a chunk of data to the sink
    // @param chunk: data to be flushed
    // @param seg_info: output segment metadata
    // @param eos: whether this is the end of the stream
    // @param flush_data_size: output parameter for the size of flushed data
    // @param slot_idx: slot index for tracking flush order in parallel flush scenarios.
    //                  Used to ensure correct ordering when merging spilled blocks.
    //                  Default -1 means slot tracking is not needed.
    virtual Status flush_chunk(const Chunk& chunk, starrocks::SegmentPB* seg_info = nullptr, bool eos = false,
                               int64_t* flush_data_size = nullptr, int64_t slot_idx = -1) = 0;
    // Flush a chunk with delete operations for primary key tables
    // @param slot_idx: see flush_chunk() for details
    virtual Status flush_chunk_with_deletes(const Chunk& upserts, const Column& deletes, SegmentPB* seg_info = nullptr,
                                            bool eos = false, int64_t* flush_data_size = nullptr,
                                            int64_t slot_idx = -1) = 0;

    // If true, the memtable does NOT split upserts/deletes; it keeps the trailing __op column in the
    // flushed chunk and hands the whole chunk to flush_chunk_with_op(). The sink then resolves the
    // upsert/delete order across flushes during its (spill) merge. Only the spill sink overrides this.
    virtual bool keep_op_column() const { return false; }

    // Flush a chunk whose last column is __op (TINYINT, REPLACE-aggregated). Only called when
    // keep_op_column() is true. Default: not supported.
    virtual Status flush_chunk_with_op(const Chunk& chunk_with_op, starrocks::SegmentPB* seg_info = nullptr,
                                       bool eos = false, int64_t* flush_data_size = nullptr, int64_t slot_idx = -1) {
        return Status::NotSupported("flush_chunk_with_op not supported");
    }

    // The schema of the segments that the next flushes write, a subset of the columns of the sink's writer that
    // keeps its key columns: a flexible partial update memtable holds only the columns its rows declare (see
    // MemTable::widen()). Called by the flush right before it writes. Only a sink that writes segments in flush
    // order supports it.
    virtual Status set_segment_schema(std::shared_ptr<const TabletSchema> schema) {
        return Status::NotSupported("this memtable sink writes every segment with the schema of its writer");
    }

    virtual int64_t txn_id() = 0;
    virtual int64_t tablet_id() = 0;
};

} // namespace starrocks
