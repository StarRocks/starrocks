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
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "column/vectorized_fwd.h"
#include "runtime/memory/column_allocator.h"

namespace starrocks {

struct JoinHashTableItems;

// Finds the build rows that a null aware left anti join with several keys has to check because of a NULL key.
//
// (a, b) NOT IN (SELECT x, y ...): NULL may be equal to anything, so (1, NULL) of the subquery also removes the outer
// row (1, 1). The hash table of the join cannot find such pairs, because it compares all keys. There are two cases:
//
// 1. The probe row has no NULL. All build rows with a NULL are in one hash table on all keys, with NULL as an ordinary
//    value. If the build side has rows like (x, NULL) and (NULL, y), look up (1, NULL) and (NULL, 1) for (1, 1).
//    This table is created together with the hash table of the join.
// 2. The probe row has a NULL, like (3, NULL). It can match (3, anything), so another table without the second key is
//    needed, with all build rows. Which keys are NULL is only known when the probe rows arrive, so such a table is
//    created when it is needed for the first time.
//
// The result is a superset of the matching rows: only hash values are compared, and some key types are not compared at
// all. The other conjuncts of the join decide.
class NullAwareKeyIndex {
public:
    // Bit i stands for join key i. Keys from 64 on are not compared.
    using KeyMask = uint64_t;

    struct KeyTable;

    // State of one prober.
    struct ProbeState {
        // The index the state belongs to.
        std::shared_ptr<NullAwareKeyIndex> owner;
        // Whether the probe chunk needs the index.
        bool active = false;
        // Hash values of the probe chunk for each key.
        std::vector<Buffer<uint32_t>> key_hashes;
        // Tables for the probe rows with a NULL, by the NULL keys.
        std::unordered_map<KeyMask, const KeyTable*> tables;
        // Result of find_candidates().
        Buffer<uint32_t> candidates;
    };

    // The hash table of the join must be ready.
    explicit NullAwareKeyIndex(const JoinHashTableItems& table_items);
    ~NullAwareKeyIndex();

    // Called once for each probe chunk. `is_nulls` tells which probe rows have a NULL key, nullptr if none has.
    void prepare_probe(const Columns& key_columns, size_t row_count, const uint8_t* is_nulls, ProbeState* state) const;

    // Puts the build rows to be checked for a probe row into state->candidates.
    void find_candidates(const Columns& key_columns, const uint8_t* is_nulls, size_t probe_row, ProbeState* state);

    size_t memory_usage() const { return _memory_usage; }

private:
    // A table for the probe rows with the same NULL keys.
    struct LazyTable {
        std::mutex mutex;
        std::unique_ptr<const KeyTable> table;
    };

    KeyMask _null_keys(const Columns& key_columns, size_t row) const;
    // Hash value of a row. `key_hash(i)` returns the hash value of key i.
    template <class F>
    uint32_t _hash_row(KeyMask keys, KeyMask null_keys, F&& key_hash) const;
    std::unique_ptr<const KeyTable> _create_table(KeyMask ignored_keys, bool only_null_rows);
    bool _same_keys(KeyMask keys, uint32_t left, uint32_t right) const;
    // Returns nullptr if there are too many tables.
    const KeyTable* _get_lazy_table(KeyMask probe_nulls);

    const JoinHashTableItems& _table_items;
    KeyMask _all_keys = 0;
    // Keys that can be compared by hash value.
    KeyMask _hashable_keys = 0;
    // Keys for which NULL is not an ordinary value.
    KeyMask _null_aware_keys = 0;
    // Build rows with the same keys give the same result, one of them is enough.
    bool _distinct = false;

    // Case 1, nullptr if the build side has no NULL.
    std::unique_ptr<const KeyTable> _null_rows;
    // Case 2. The mutex only protects the map, not the creation of a table.
    std::mutex _mutex;
    std::map<KeyMask, LazyTable> _lazy_tables;

    std::atomic<size_t> _memory_usage{0};
};

} // namespace starrocks
