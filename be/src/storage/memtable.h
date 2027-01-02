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

#include <atomic>
#include <memory>
#include <ostream>
#include <vector>

#include "column/schema.h"
#include "column/sorting/sort_permute.h"
#include "column/vectorized_fwd.h"
#include "common/storage_define.h"
#include "gen_cpp/data.pb.h"
#include "gen_cpp/olap_file.pb.h"
#include "runtime/mem_tracker_fwd.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/chunk_aggregator.h"
#include "storage_primitive/primary_key_encoding_types.h"

namespace starrocks {

class SlotDescriptor;
class TabletSchema;

class MemTableSink;
class FlexibleRowMerger;

struct MemtableStats {
    // The number of insert operation
    std::atomic_int32_t insert_count = 0;
    // Accumulated time to insert
    std::atomic_int64_t insert_time_ns = 0;
    // Time to finalize
    std::atomic_int64_t finalize_time_ns = 0;
    // The number of sort operation
    std::atomic_int32_t sort_count = 0;
    // Accumulated time to sort
    std::atomic_int64_t sort_time_ns = 0;
    // The number of agg operation
    std::atomic_int32_t agg_count = 0;
    // Accumulated time to aggregate
    std::atomic_int64_t agg_time_ns = 0;
    // Time to flush the memtable
    std::atomic_int64_t flush_time_ns = 0;
    // IO time for flush
    std::atomic_int64_t io_time_ns = 0;
    // Memory size to flush
    std::atomic_int64_t flush_memory_size = 0;
    // Disk size to flush
    std::atomic_int64_t flush_disk_size = 0;

    MemtableStats& operator+=(const MemtableStats& other) {
        insert_count += other.insert_count;
        insert_time_ns += other.insert_time_ns;
        finalize_time_ns += other.finalize_time_ns;
        sort_count += other.sort_count;
        sort_time_ns += other.sort_time_ns;
        agg_count += other.agg_count;
        agg_time_ns += other.agg_time_ns;
        flush_time_ns += other.flush_time_ns;
        io_time_ns += other.io_time_ns;
        flush_memory_size += other.flush_memory_size;
        flush_disk_size += other.flush_disk_size;
        return *this;
    }
};

class MemTable {
public:
    MemTable(int64_t tablet_id, const Schema* schema, const std::vector<SlotDescriptor*>* slot_descs,
             MemTableSink* sink, MemTracker* mem_tracker);

    MemTable(int64_t tablet_id, const Schema* schema, MemTableSink* sink, int64_t max_buffer_size,
             MemTracker* mem_tracker);

    MemTable(int64_t tablet_id, const Schema* schema, const std::vector<SlotDescriptor*>* slot_descs,
             MemTableSink* sink, std::string merge_condition, MemTracker* mem_tracker);

    ~MemTable();

    Status prepare(PrimaryKeyEncodingType pk_encoding_type);

    int64_t tablet_id() const { return _tablet_id; }

    // the total memory used (contain tmp chunk and aggregator chunk)
    size_t memory_usage() const;
    MemTracker* mem_tracker() { return _mem_tracker; }

    // buffer memory usage for write segment
    size_t write_buffer_size() const;
    size_t write_buffer_rows() const;

    // return true suggests caller should flush this memory table
    StatusOr<bool> insert(const Chunk& chunk, const uint32_t* indexes, uint32_t from, uint32_t size);

    Status flush(SegmentPB* seg_info = nullptr, bool eos = false, int64_t* flush_data_size = nullptr,
                 int64_t slot_idx = -1);

    Status finalize();

    bool is_full() const;

    void set_write_buffer_row(size_t max_buffer_row) { _max_buffer_row = max_buffer_row; }

    static Schema convert_schema(const TabletSchemaCSPtr& tablet_schema,
                                 const std::vector<SlotDescriptor*>* slot_descs);

    ChunkPtr get_result_chunk() { return _result_chunk; }

    // Whether finalize() has split deleted keys off the result chunk. It does not when the sink keeps the __op column.
    bool has_deletes() const { return _deletes != nullptr; }

    bool check_supported_column_partial_update(const Chunk& chunk);

    const MemtableStats& get_stat() const { return _stats; }

    // Flexible partial update: the columns a memtable holds when it holds only some of the fields of the schema
    // of its FlexibleRowMerger (see widen()).
    struct FlexibleColumns {
        // The fields of the merger's schema the memtable holds, ascending.
        std::vector<uint32_t> fields;
        std::unique_ptr<Schema> schema;
        // The load slot of each of those fields.
        std::vector<SlotDescriptor*> slots;
        // The schema of the segments the memtable flushes, or nullptr when they have the columns of the sink's
        // writer.
        TabletSchemaCSPtr segment_schema;
    };

    // Flexible partial update: the rows of a repeated key are merged column by column instead of the last
    // row replacing the others. `merger` must outlive the memtable. `columns` are the columns the memtable holds,
    // when it holds only some of the fields of the merger's schema, or nullptr; the memtable is made with their
    // schema and slots, and keeps them until it is destroyed.
    void set_flexible_row_merger(FlexibleRowMerger* merger, std::shared_ptr<const FlexibleColumns> columns = nullptr) {
        DCHECK(columns == nullptr || (_vectorized_schema == columns->schema.get() && _slot_descs == &columns->slots));
        _flexible_row_merger = merger;
        _flexible_columns = std::move(columns);
    }

    // Flexible partial update: makes the memtable hold `wider`, which keep every column it holds, in the same
    // order, and add some, and releases the columns it held. The rows inserted so far take the default value in
    // the added columns: none of them declares those columns, so neither the merge nor the publish reads the
    // value.
    Status widen(std::shared_ptr<const FlexibleColumns> wider);

private:
    Status _merge();

    Status _sort(bool is_final, bool by_sort_key = false);
    Status _sort_column_inc(bool by_sort_key = false);
    void _append_to_sorted_chunk(Chunk* src, Chunk* dest, bool is_final);

    // When `skipped` is not nullptr and no two rows of _result_chunk share a key, leaves _result_chunk as it is,
    // without aggregating it, and sets *skipped.
    Status _aggregate(bool is_final, bool* skipped = nullptr);
    // Turns the sorted rows in _result_chunk, the last sorted run of the memtable, into its final result, also in
    // _result_chunk. Skips the aggregation when no two rows share a key.
    Status _aggregate_final();

    Status _split_upserts_deletes(ChunkPtr& src, ChunkPtr* upserts, MutableColumnPtr* deletes);

    ChunkPtr _chunk;
    ChunkPtr _result_chunk;

    // for sort by columns
    SmallPermutation _permutations;
    std::vector<uint32_t> _selective_values;

    int64_t _tablet_id;

    // Flexible partial update: the columns the memtable holds when it holds only some (see widen()), or nullptr.
    // _vectorized_schema, _slot_descs and _aggregator point into them, so this member comes before those and is
    // destroyed after them.
    std::shared_ptr<const FlexibleColumns> _flexible_columns;

    const Schema* _vectorized_schema;
    // the slot in _slot_descs are in order of tablet's schema
    const std::vector<SlotDescriptor*>* _slot_descs;
    KeysType _keys_type;

    MemTableSink* _sink;

    // aggregate
    std::unique_ptr<ChunkAggregator> _aggregator;

    uint64_t _merge_count = 0;

    bool _has_op_slot = false;
    MutableColumnPtr _deletes;

    std::string _merge_condition;

    // Keep this fallback value in sync with config::write_buffer_size default.
    int64_t _max_buffer_size = 104857600;
    // initial value is max size
    size_t _max_buffer_row = std::numeric_limits<size_t>::max();
    size_t _total_rows = 0;
    size_t _merged_rows = 0;

    // memory statistic
    MemTracker* _mem_tracker = nullptr;
    // memory usage and bytes usage calculation cost of object column is high,
    // so cache calculated memory usage and bytes usage to avoid repeated calculation.
    size_t _chunk_memory_usage = 0;
    size_t _chunk_bytes_usage = 0;
    size_t _aggregator_memory_usage = 0;
    size_t _aggregator_bytes_usage = 0;

    MemtableStats _stats;
    PrimaryKeyEncodingType _pk_encoding_type = PrimaryKeyEncodingType::PK_ENCODING_TYPE_NONE;
    FlexibleRowMerger* _flexible_row_merger = nullptr;
};

inline std::ostream& operator<<(std::ostream& os, const MemTable& table) {
    os << "MemTable(addr=" << &table << ", tablet=" << table.tablet_id() << ", mem=" << table.memory_usage();
    return os;
}

} // namespace starrocks
