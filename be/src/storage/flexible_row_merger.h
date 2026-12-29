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

#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "column/vectorized_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/status.h"
#include "common/statusor.h"

namespace starrocks {

class Schema;

// Flexible partial update: merges the rows that one load writes for the same primary key, so that the
// key ends with, for every column, the value of the last row that declares the column.
//
// A primary key memtable sorts its rows by key and keeps the last row of every key. For a flexible load
// that would lose the columns that only the earlier rows of a key declare, so a flexible memtable hands
// its sorted rows to merge() instead. Every column of the merged row comes from the last row of the key
// that declares it, and the merged row declares the union of the column sets of those rows. Deletes keep
// the semantics of a plain load: when the last row of a key is a delete, the key is deleted, and a delete
// followed by more rows of the key is dropped together with the rows before it, as the memtable of a
// plain load drops them.
//
// The rows arrive with the set ids of the load's dictionary (FlexiblePartialUpdateRegistry), which the
// load's sender assigns and keeps extending, so the writer cannot add the unions to it. Instead every
// writer keeps its own dictionary over the columns of its memtable schema, merge() rewrites every row's
// set id into an id of that dictionary, and the writer records it in the rowset.
//
// A sort key (ORDER BY) may hold value columns. The memtable orders the merged rows of a segment by the
// sort key, and the publish keeps that row order when it fills in the columns a row omits, so a row that
// omitted a sort key column would be ordered by the placeholder it carries in the column. The writer
// therefore fails the load when a row other than a delete omits one (see first_omitted_sort_key_column()).
// When every such row declares the whole sort key, so does every merged row.
//
// Thread-safe.
class FlexibleRowMerger {
public:
    // `schema` is the memtable schema: the key columns, the value columns, "__cset__" at `cset_column`, and
    // "__op" at `op_column`, or -1 when the load has no "__op" column.
    FlexibleRowMerger(int64_t txn_id, const Schema& schema, int cset_column, int op_column);

    // Replaces `*chunk`, whose rows are sorted by primary key with the rows of a key in load order, by one
    // row per key. `fields` is the field of the memtable schema that each column of `*chunk` holds, ascending,
    // when the chunk holds only some of them (the key columns, "__cset__", "__op" and the value columns its rows
    // declare), or nullptr when it holds them all.
    Status merge(ChunkPtr* chunk, const std::vector<uint32_t>* fields = nullptr);

    // Sets in `declared`, one entry per field of the memtable schema, the fields that the rows `indexes[0, size)`
    // of a load chunk declare, `cset` being the chunk's "__cset__" column. Returns whether it set one that was
    // not set yet.
    StatusOr<bool> mark_declared(const Column& cset, const uint32_t* indexes, uint32_t size,
                                 std::vector<uint8_t>* declared);

    // This writer's dictionary, index == set id: for every set, the memtable columns it declares.
    std::vector<std::vector<uint32_t>> column_sets() const;

    // Whether the sort key of the memtable schema holds a value column. Every row carries the whole
    // primary key, so only a value column of the sort key can be missing from a row.
    bool sort_key_has_value_columns() const { return !_sort_key_value_fields.empty(); }

    // The first value column of the sort key (a memtable column) that the load's set `load_set_id` does
    // not declare, or -1 when the set declares all of them. It enters the set into this writer's dictionary
    // as merge() does, so the set is decoded once.
    StatusOr<int> first_omitted_sort_key_column(int16_t load_set_id);

private:
    using Members = std::vector<uint8_t>;

    static constexpr int32_t kUnresolved = -1;

    // Maps the load's set ids of `ids` to this writer's set ids.
    Status _to_local_ids(const int16_t* ids, size_t n, std::vector<ColumnSetId>* local_ids);
    // Copies the sets of the load's dictionary that this writer does not hold yet. The dictionary must hold at
    // least `min_size` sets.
    Status _refresh_load_sets(size_t min_size);
    // The memtable columns that the load's set `load_id` declares.
    Members _members_of_load_set(size_t load_id) const;
    // Interns the load's set `load_id` into this writer's dictionary.
    StatusOr<ColumnSetId> _resolve(size_t load_id);
    StatusOr<ColumnSetId> _intern(const Members& members);

    const int64_t _txn_id;
    std::vector<std::string> _field_names;
    const size_t _num_key_fields;
    const int _cset_column;
    const int _op_column;
    // The value columns of the sort key of the memtable schema, in sort key order.
    std::vector<uint32_t> _sort_key_value_fields;

    mutable std::mutex _mu;
    // The sets of the load's dictionary copied so far: set id -> column names.
    std::vector<std::vector<std::string>> _load_sets;
    // The load's set id -> this writer's set id, or kUnresolved while no row used it.
    std::vector<int32_t> _local_of_load;
    // This writer's set id -> for every memtable column, whether the set declares it.
    std::vector<Members> _sets;
    std::unordered_map<std::string, ColumnSetId> _index;
};

} // namespace starrocks
