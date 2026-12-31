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

#include "base/simd/simd.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "exec/join/join_hash_table_descriptor.h"

namespace starrocks {

namespace {

// An index of all build rows is needed for each set of NULL keys on the probe side. Limit the memory they take.
constexpr size_t MAX_INDEXED_ROWS_FACTOR = 8;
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

const Column* data_column_of(const ColumnPtr& column) {
    return ColumnHelper::get_data_column(column.get());
}

uint32_t combine_hash(uint32_t seed, uint32_t hash) {
    uint64_t h = (static_cast<uint64_t>(seed) ^ hash) * 0x9E3779B97F4A7C15ULL;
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
    DCHECK_LE(num_keys, MAX_KEYS);
    for (size_t i = 0; i < num_keys; i++) {
        const auto& key = table_items.join_keys[i];
        _all_keys |= KeyMask(1) << i;
        if (!key.is_null_safe_equal && is_hashable(key.type->type)) {
            _hashable_keys |= KeyMask(1) << i;
        }
    }
    const auto& nulls = table_items.build_key_nulls;
    _has_null_rows = !nulls.empty() && SIMD::find_nonzero(nulls, 1) < nulls.size();
}

NullAwareKeyIndex::KeyMask NullAwareKeyIndex::_null_mask(const Columns& key_columns, size_t row) const {
    KeyMask mask = 0;
    for (size_t i = 0; i < key_columns.size(); i++) {
        if (!_table_items.join_keys[i].is_null_safe_equal && key_columns[i]->is_null(row)) {
            mask |= KeyMask(1) << i;
        }
    }
    return mask;
}

void NullAwareKeyIndex::prepare_probe(const Columns& key_columns, size_t row_count, const uint8_t* null_array,
                                      ProbeState* state) const {
    state->active = _has_null_rows || null_array != nullptr;
    state->null_masks.clear();
    if (!state->active) {
        return;
    }

    if (null_array != nullptr) {
        state->null_masks.resize(row_count, 0);
        for (size_t i = 0; i < row_count; i++) {
            if (null_array[i] != 0) {
                state->null_masks[i] = _null_mask(key_columns, i);
            }
        }
    }

    state->key_hashes.resize(key_columns.size());
    for_each_key(_hashable_keys, [&](size_t key) {
        auto& hashes = state->key_hashes[key];
        hashes.assign(row_count, 0);
        data_column_of(key_columns[key])->crc32_hash(hashes.data(), 0, row_count);
    });
}

void NullAwareKeyIndex::find_candidates(size_t probe_row, ProbeState* state) {
    state->candidates.clear();
    const KeyMask probe_nulls = state->null_masks.empty() ? 0 : state->null_masks[probe_row];

    auto [it, inserted] = state->lookups.try_emplace(probe_nulls, nullptr);
    if (it->second == nullptr) {
        it->second = _get_lookups(probe_nulls);
    }

    for (const auto& lookup : *it->second) {
        if (lookup.index == nullptr) {
            _for_each_row(lookup.build_nulls, [&](uint32_t row) { state->candidates.emplace_back(row); });
            continue;
        }
        const auto& index = *lookup.index;
        uint32_t hash = 0;
        for_each_key(lookup.compared_keys & _hashable_keys,
                     [&](size_t key) { hash = combine_hash(hash, state->key_hashes[key][probe_row]); });
        for (uint32_t e = index.first[hash & (index.first.size() - 1)]; e != 0; e = index.next[e]) {
            if (index.hashes[e] == hash) {
                state->candidates.emplace_back(index.rows[e]);
            }
        }
    }
}

template <class F>
void NullAwareKeyIndex::_for_each_row(KeyMask build_nulls, F&& f) const {
    if (build_nulls != 0) {
        for (uint32_t row : _null_groups.at(build_nulls)) {
            f(row);
        }
        return;
    }
    const auto& nulls = _table_items.build_key_nulls;
    for (uint32_t row = 1; row <= _table_items.row_count; row++) {
        if (nulls.empty() || nulls[row] == 0) {
            f(row);
        }
    }
}

size_t NullAwareKeyIndex::_group_size(KeyMask build_nulls) const {
    return build_nulls != 0 ? _null_groups.at(build_nulls).size() : _table_items.row_count - _num_null_rows;
}

void NullAwareKeyIndex::_init_groups() {
    if (_groups_ready) {
        return;
    }
    // Start again if an earlier call failed to allocate memory.
    _null_groups.clear();
    _num_null_rows = 0;
    if (_has_null_rows) {
        const auto& nulls = _table_items.build_key_nulls;
        const size_t end = _table_items.row_count + 1;
        for (size_t row = SIMD::find_nonzero(nulls, 1); row < end; row = SIMD::find_nonzero(nulls, row + 1)) {
            _null_groups[_null_mask(_table_items.key_columns, row)].emplace_back(row);
            _num_null_rows++;
        }
    }
    _groups_ready = true;
}

const std::vector<NullAwareKeyIndex::Lookup>* NullAwareKeyIndex::_get_lookups(KeyMask probe_nulls) {
    std::lock_guard guard(_mutex);
    if (auto it = _lookups.find(probe_nulls); it != _lookups.end()) {
        return it->second.get();
    }
    _init_groups();

    auto lookups = std::make_unique<std::vector<Lookup>>();
    auto add = [&](KeyMask build_nulls) {
        const KeyMask compared_keys = _all_keys & ~(probe_nulls | build_nulls);
        lookups->push_back({compared_keys, build_nulls, _get_index(build_nulls, compared_keys)});
    };
    // Without a NULL on both sides, the hash table of the join finds the rows.
    if (probe_nulls != 0 && _group_size(0) > 0) {
        add(0);
    }
    for (const auto& [build_nulls, _] : _null_groups) {
        add(build_nulls);
    }
    return _lookups.emplace(probe_nulls, std::move(lookups)).first->second.get();
}

const NullAwareKeyIndex::HashIndex* NullAwareKeyIndex::_get_index(KeyMask build_nulls, KeyMask compared_keys) {
    const auto id = std::make_pair(build_nulls, compared_keys);
    if (auto it = _indexes.find(id); it != _indexes.end()) {
        return it->second.get();
    }
    if (_num_indexed_rows > MAX_INDEXED_ROWS_FACTOR * _table_items.row_count) {
        return nullptr;
    }
    auto index = std::make_unique<HashIndex>();
    _build_index(build_nulls, compared_keys, index.get());
    _num_indexed_rows += index->rows.size();
    return _indexes.emplace(id, std::move(index)).first->second.get();
}

bool NullAwareKeyIndex::_equals(KeyMask compared_keys, uint32_t left, uint32_t right) const {
    bool equal = true;
    for_each_key(compared_keys, [&](size_t key) {
        const auto* column = data_column_of(_table_items.key_columns[key]);
        equal = equal && column->compare_at(left, right, *column, -1) == 0;
    });
    return equal;
}

void NullAwareKeyIndex::_build_index(KeyMask build_nulls, KeyMask compared_keys, HashIndex* index) const {
    // Rows with the same compared keys give the same result if there is no other condition, one of them is enough.
    const bool distinct = _table_items.only_null_aware_key_conjuncts && (compared_keys & ~_hashable_keys) == 0;

    // Entry 0 is the end of a chain.
    index->first.assign(16, 0);
    index->next.assign(1, 0);
    index->rows.assign(1, 0);
    index->hashes.assign(1, 0);

    auto insert = [&](uint32_t row, uint32_t hash) {
        if (distinct) {
            for (uint32_t e = index->first[hash & (index->first.size() - 1)]; e != 0; e = index->next[e]) {
                if (index->hashes[e] == hash && _equals(compared_keys, index->rows[e], row)) {
                    return;
                }
            }
        }
        if (index->rows.size() > index->first.size()) {
            index->first.assign(index->first.size() * 2, 0);
            for (uint32_t e = 1; e < index->rows.size(); e++) {
                auto& head = index->first[index->hashes[e] & (index->first.size() - 1)];
                index->next[e] = head;
                head = e;
            }
        }
        auto& head = index->first[hash & (index->first.size() - 1)];
        index->next.emplace_back(head);
        head = index->rows.size();
        index->rows.emplace_back(row);
        index->hashes.emplace_back(hash);
    };

    std::vector<uint32_t> rows;
    std::vector<uint32_t> hashes;
    std::vector<uint32_t> key_hashes;
    auto flush = [&]() {
        if (rows.empty()) {
            return;
        }
        const uint32_t from = rows.front();
        const uint32_t to = rows.back() + 1;
        // Hash the whole range if the rows are close together.
        const bool dense = to - from <= 2 * rows.size();
        hashes.assign(rows.size(), 0);
        for_each_key(compared_keys & _hashable_keys, [&](size_t key) {
            const auto* column = data_column_of(_table_items.key_columns[key]);
            key_hashes.assign(dense ? to - from : rows.size(), 0);
            if (dense) {
                column->crc32_hash(key_hashes.data() - from, from, to);
            }
            for (size_t i = 0; i < rows.size(); i++) {
                if (!dense) {
                    column->crc32_hash_at(&key_hashes[i], rows[i]);
                }
                hashes[i] = combine_hash(hashes[i], key_hashes[dense ? rows[i] - from : i]);
            }
        });
        for (size_t i = 0; i < rows.size(); i++) {
            insert(rows[i], hashes[i]);
        }
        rows.clear();
    };

    rows.reserve(HASH_BATCH_SIZE);
    _for_each_row(build_nulls, [&](uint32_t row) {
        rows.emplace_back(row);
        if (rows.size() == HASH_BATCH_SIZE) {
            flush();
        }
    });
    flush();
}

} // namespace starrocks
