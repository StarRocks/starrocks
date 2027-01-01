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

#include "exec/join/null_aware_key_index.h"

#include <algorithm>

#include "base/phmap/phmap.h"
#include "base/simd/simd.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "exec/join/join_hash_map_helper.h"
#include "exec/join/join_hash_table_descriptor.h"

namespace starrocks {

// A chained hash table like the one of the join, but on some of the keys and with NULL as an ordinary value.
// Entry 0 is the end of a chain.
struct NullAwareKeyIndex::KeyTable {
    KeyMask keys = 0;
    // The different sets of NULL keys of the rows. Each of them needs one lookup.
    std::vector<KeyMask> null_key_sets;

    Buffer<uint32_t> first;
    Buffer<uint32_t> next;
    Buffer<uint32_t> hashes;
    Buffer<uint32_t> rows;

    uint32_t bucket(uint32_t hash) const { return hash & (first.size() - 1); }

    size_t memory_usage() const {
        return (first.capacity() + next.capacity() + hashes.capacity() + rows.capacity()) * sizeof(uint32_t);
    }
};

namespace {

// Limits the memory, each table may contain all build rows.
constexpr size_t MAX_LAZY_TABLES = 8;
constexpr size_t MAX_MASK_KEYS = 64;
constexpr uint32_t HASH_BATCH_SIZE = 4096;

// Types whose values are equal if and only if their hash inputs are the same. Not so for FLOAT and DOUBLE (0.0 = -0.0).
bool is_hashable(LogicalType type) {
    switch (type) {
    case TYPE_BOOLEAN:
    case TYPE_TINYINT:
    case TYPE_SMALLINT:
    case TYPE_INT:
    case TYPE_BIGINT:
    case TYPE_LARGEINT:
    case TYPE_DECIMAL32:
    case TYPE_DECIMAL64:
    case TYPE_DECIMAL128:
    case TYPE_DATE:
    case TYPE_DATETIME:
    case TYPE_CHAR:
    case TYPE_VARCHAR:
        return true;
    default:
        return false;
    }
}

uint32_t combine_hash(uint32_t seed, uint32_t hash) {
    const uint64_t h = (static_cast<uint64_t>(seed) ^ hash) * 0x9E3779B97F4A7C15ULL;
    return static_cast<uint32_t>(h >> 32);
}

template <class F>
void for_each_key(NullAwareKeyIndex::KeyMask keys, F&& f) {
    for (; keys != 0; keys &= keys - 1) {
        f(static_cast<size_t>(__builtin_ctzll(keys)));
    }
}

} // namespace

NullAwareKeyIndex::NullAwareKeyIndex(const JoinHashTableItems& table_items) : _table_items(table_items) {
    const size_t num_keys = table_items.join_keys.size();
    for (size_t i = 0; i < std::min(num_keys, MAX_MASK_KEYS); i++) {
        const auto& key = table_items.join_keys[i];
        const KeyMask bit = KeyMask(1) << i;
        _all_keys |= bit;
        if (!key.is_null_safe_equal) {
            _null_aware_keys |= bit;
            if (is_hashable(key.type->type)) {
                _hashable_keys |= bit;
            }
        }
    }
    _distinct = table_items.only_null_aware_key_conjuncts && num_keys <= MAX_MASK_KEYS;

    const auto& is_nulls = table_items.build_key_nulls;
    if (!is_nulls.empty() && SIMD::find_nonzero(is_nulls, 1) < is_nulls.size()) {
        _null_rows = _create_table(0, true);
    }
}

NullAwareKeyIndex::~NullAwareKeyIndex() = default;

NullAwareKeyIndex::KeyMask NullAwareKeyIndex::_null_keys(const Columns& key_columns, size_t row) const {
    KeyMask null_keys = 0;
    for_each_key(_null_aware_keys,
                 [&](size_t key) { null_keys |= static_cast<KeyMask>(key_columns[key]->is_null(row)) << key; });
    return null_keys;
}

template <class F>
uint32_t NullAwareKeyIndex::_hash_row(KeyMask keys, KeyMask null_keys, F&& key_hash) const {
    // Key i and key i + 32 must give different values, so mix the lower half first.
    uint32_t hash = combine_hash(0, static_cast<uint32_t>(null_keys));
    hash = combine_hash(hash, static_cast<uint32_t>(null_keys >> 32));
    for_each_key(keys & _hashable_keys & ~null_keys, [&](size_t key) { hash = combine_hash(hash, key_hash(key)); });
    return hash;
}

bool NullAwareKeyIndex::_same_keys(KeyMask keys, uint32_t left, uint32_t right) const {
    bool same = true;
    for_each_key(keys, [&](size_t key) {
        const auto& column = _table_items.key_columns[key];
        same = same && column->compare_at(left, right, *column, -1) == 0;
    });
    return same;
}

std::unique_ptr<const NullAwareKeyIndex::KeyTable> NullAwareKeyIndex::_create_table(KeyMask ignored_keys,
                                                                                    bool only_null_rows) {
    const auto& key_columns = _table_items.key_columns;
    const uint8_t* is_nulls = _table_items.build_key_nulls.empty() ? nullptr : _table_items.build_key_nulls.data();
    const uint32_t end = _table_items.row_count + 1;

    auto table = std::make_unique<KeyTable>();
    table->keys = _all_keys & ~ignored_keys;
    // Keys that are not hashed cannot be told apart by the lookup, keep all rows then.
    const bool distinct = _distinct && (table->keys & ~_hashable_keys) == 0;

    const size_t num_rows = only_null_rows ? SIMD::count_nonzero(is_nulls + 1, end - 1) : _table_items.row_count;
    table->first.assign(JoinHashMapHelper::calc_bucket_size(num_rows + 1), 0);
    table->next.assign(1, 0);
    table->hashes.assign(1, 0);
    table->rows.assign(1, 0);

    auto insert = [&](uint32_t row, uint32_t hash) {
        uint32_t& head = table->first[table->bucket(hash)];
        if (distinct) {
            for (uint32_t entry = head; entry != 0; entry = table->next[entry]) {
                if (table->hashes[entry] == hash && _same_keys(table->keys, table->rows[entry], row)) {
                    return;
                }
            }
        }
        table->next.emplace_back(head);
        head = table->rows.size();
        table->hashes.emplace_back(hash);
        table->rows.emplace_back(row);
    };

    phmap::flat_hash_set<KeyMask> null_key_sets;
    std::vector<Buffer<uint32_t>> key_hashes(key_columns.size());
    for (uint32_t from = 1; from < end; from += HASH_BATCH_SIZE) {
        const uint32_t to = std::min(end, from + HASH_BATCH_SIZE);
        if (only_null_rows && !SIMD::contain_nonzero(_table_items.build_key_nulls, from, to - from)) {
            continue;
        }
        for_each_key(table->keys & _hashable_keys, [&](size_t key) {
            key_hashes[key].assign(to - from, 0);
            ColumnHelper::get_data_column(key_columns[key].get())->crc32_hash(key_hashes[key].data() - from, from, to);
        });
        for (uint32_t row = from; row < to; row++) {
            const bool has_null = is_nulls != nullptr && is_nulls[row] != 0;
            if (only_null_rows && !has_null) {
                continue;
            }
            const KeyMask null_keys = has_null ? _null_keys(key_columns, row) & table->keys : 0;
            if (null_key_sets.insert(null_keys).second) {
                table->null_key_sets.emplace_back(null_keys);
            }
            insert(row, _hash_row(table->keys, null_keys, [&](size_t key) { return key_hashes[key][row - from]; }));
        }
    }
    _memory_usage += table->memory_usage();
    return table;
}

const NullAwareKeyIndex::KeyTable* NullAwareKeyIndex::_get_lazy_table(KeyMask probe_nulls) {
    LazyTable* lazy_table = nullptr;
    {
        std::lock_guard guard(_mutex);
        auto it = _lazy_tables.find(probe_nulls);
        if (it == _lazy_tables.end()) {
            if (_lazy_tables.size() >= MAX_LAZY_TABLES) {
                return nullptr;
            }
            it = _lazy_tables.try_emplace(probe_nulls).first;
        }
        lazy_table = &it->second;
    }
    // Only the probers that need the same table wait for it.
    std::lock_guard guard(lazy_table->mutex);
    if (lazy_table->table == nullptr) {
        lazy_table->table = _create_table(probe_nulls, false);
    }
    return lazy_table->table.get();
}

void NullAwareKeyIndex::prepare_probe(const Columns& key_columns, size_t row_count, const uint8_t* is_nulls,
                                      ProbeState* state) const {
    state->active = _null_rows != nullptr || is_nulls != nullptr;
    if (!state->active) {
        return;
    }
    state->key_hashes.resize(key_columns.size());
    for_each_key(_hashable_keys, [&](size_t key) {
        auto& hashes = state->key_hashes[key];
        hashes.assign(row_count, 0);
        ColumnHelper::get_data_column(key_columns[key].get())->crc32_hash(hashes.data(), 0, row_count);
    });
}

void NullAwareKeyIndex::find_candidates(const Columns& key_columns, const uint8_t* is_nulls, size_t probe_row,
                                        ProbeState* state) {
    auto& candidates = state->candidates;
    candidates.clear();

    const KeyTable* table = _null_rows.get();
    if (is_nulls != nullptr && is_nulls[probe_row] != 0) {
        const KeyMask probe_nulls = _null_keys(key_columns, probe_row);
        auto [it, inserted] = state->tables.try_emplace(probe_nulls, nullptr);
        if (inserted) {
            it->second = _get_lazy_table(probe_nulls);
        }
        table = it->second;
        if (table == nullptr) {
            // Too many tables, check all build rows.
            for (uint32_t row = 1; row <= _table_items.row_count; row++) {
                candidates.emplace_back(row);
            }
            return;
        }
    }
    if (table == nullptr) {
        return;
    }

    for (const KeyMask null_keys : table->null_key_sets) {
        const uint32_t hash =
                _hash_row(table->keys, null_keys, [&](size_t key) { return state->key_hashes[key][probe_row]; });
        for (uint32_t entry = table->first[table->bucket(hash)]; entry != 0; entry = table->next[entry]) {
            if (table->hashes[entry] == hash) {
                candidates.emplace_back(table->rows[entry]);
            }
        }
    }
}

} // namespace starrocks
