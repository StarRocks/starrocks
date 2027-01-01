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

#include <optional>
#include <utility>
#include <vector>

#include "common/runtime_profile.h"
#include "exec/join/join_hash_map.h"
#include "exec/join/join_hash_map_base.h"

namespace starrocks {

// ------------------------------------------------------------------------------------
// JoinHashTable
// ------------------------------------------------------------------------------------

class JoinHashTable {
public:
    JoinHashTable() = default;
    ~JoinHashTable() = default;

    // Disable copy ctor and assignment.
    JoinHashTable(const JoinHashTable&) = delete;
    JoinHashTable& operator=(const JoinHashTable&) = delete;
    // Enable move ctor and move assignment.
    JoinHashTable(JoinHashTable&&) = default;
    JoinHashTable& operator=(JoinHashTable&&) = default;

    // Clone a new hash table with the same hash table as this,
    // and the different probe state from this.
    JoinHashTable clone_readable_table();
    void set_probe_profile(RuntimeProfile::Counter* search_ht_timer, RuntimeProfile::Counter* output_probe_column_timer,
                           RuntimeProfile::Counter* output_build_column_timer, RuntimeProfile::Counter* probe_counter);

    void create(const HashTableParam& param);
    void close();

    Status build(RuntimeState* state, bool allow_build_empty_table = true);
    void reset_probe_state(RuntimeState* state);
    Status probe(RuntimeState* state, const Columns& key_columns, ChunkPtr* probe_chunk, ChunkPtr* chunk, bool* eos);
    Status probe_remain(RuntimeState* state, ChunkPtr* chunk, bool* eos);
    template <bool is_remain>
    Status lazy_output(RuntimeState* state, ChunkPtr* probe_chunk, ChunkPtr* result_chunk);

    void append_chunk(const ChunkPtr& chunk, const Columns& key_columns);

    // Build rows with their join keys: a chunk, or the contents of another hash table.
    struct BuildRows {
        size_t num_rows() const { return chunk->num_rows() - first_row; }

        ChunkPtr chunk;
        Columns key_columns;
        size_t first_row = 0; // 1 for a hash table, to skip its dummy row
    };
    // Appends all sources one column at a time and frees each source column once it is copied, so that only one column
    // is held twice, not the whole build side.
    void append_by_column(std::vector<BuildRows> sources);

    // convert input column to spill schema order
    ChunkPtr convert_to_spill_schema(const ChunkPtr& chunk) const;

    const ChunkPtr& get_build_chunk() const { return _table_items->build_chunk; }
    Columns& get_key_columns() { return _table_items->key_columns; }
    const Columns& get_key_columns() const { return _table_items->key_columns; }
    uint32_t get_row_count() const { return _table_items->row_count; }
    size_t get_probe_column_count() const { return _table_items->probe_column_count; }
    size_t get_output_probe_column_count() const { return _table_items->output_probe_column_count; }
    size_t get_build_column_count() const { return _table_items->build_column_count; }
    size_t get_output_build_column_count() const { return _table_items->output_build_column_count; }
    size_t get_bucket_size() const { return _table_items->bucket_size; }
    float get_keys_per_bucket() const;
    std::string get_hash_map_type() const;
    void remove_duplicate_index(Filter* filter);
    JoinHashTableItems* table_items() const { return _table_items.get(); }

    int64_t mem_usage() const;
    int64_t estimate_build_memory_bytes() const;
    int64_t estimate_append_memory_bytes(const ChunkPtr& chunk) const;
    std::optional<std::pair<int64_t, int64_t>> single_int_key_min_max() const;

    static std::optional<std::pair<int64_t, int64_t>> int_column_min_max(const Column* raw_col, LogicalType lt,
                                                                         size_t start_row, size_t end_row);
    static int64_t estimate_hash_map_build_bytes(
            const std::vector<JoinKeyDesc>& join_keys, TJoinOp::type join_type, bool with_other_conjunct,
            size_t row_count, int64_t serialized_key_bytes = 0,
            std::optional<std::pair<int64_t, int64_t>> int_key_min_max = std::nullopt);

private:
    void _init_probe_column(const HashTableParam& param);
    void _init_build_column(const HashTableParam& param);
    void _init_join_keys();

    Status _check_key_columns_capacity() const;

    void _remove_duplicate_index_for_left_outer_join(Filter* filter);
    void _remove_duplicate_index_for_left_semi_join(Filter* filter);
    void _remove_duplicate_index_for_left_anti_join(Filter* filter);
    void _remove_duplicate_index_for_right_outer_join(Filter* filter);
    void _remove_duplicate_index_for_right_semi_join(Filter* filter);
    void _remove_duplicate_index_for_right_anti_join(Filter* filter);
    void _remove_duplicate_index_for_full_outer_join(Filter* filter);

    bool _is_empty_map = true;
    JoinKeyConstructorUnaryType _key_constructor_type;
    JoinHashMapMethodUnaryType _hash_map_method_type;
    std::unique_ptr<JoinHashMapBase> _hash_map;

    std::shared_ptr<JoinHashTableItems> _table_items;
    std::unique_ptr<HashTableProbeState> _probe_state = std::make_unique<HashTableProbeState>();
};
} // namespace starrocks