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
#include <map>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "column/vectorized_fwd.h"

namespace starrocks {

struct JoinHashTableItems;

// Finds the build rows that a null aware left anti join with several keys has to check because of a NULL key.
//
// (a, b) NOT IN (SELECT x, y ...): a pair of rows with a NULL key is a match if its other keys are equal, so neither row
// can be found in the hash table of the join. Pairing such a row with all rows of the other side is right but quadratic.
// Instead, the build rows are grouped by the set of their NULL keys, and each group is indexed by the keys that are not
// NULL on both sides.
//
// The result is a superset: only hash values are compared, and some key types are not compared at all. The other
// conjuncts of the join decide.
//
// The index is shared by all probers of the hash table. Its parts are built when they are needed for the first time.
class NullAwareKeyIndex {
public:
    // Bit i stands for join key i.
    using KeyMask = uint64_t;
    static constexpr size_t MAX_KEYS = 64;

    // Build rows with the same values of the compared keys, chained by hash value.
    struct HashIndex {
        std::vector<uint32_t> first;
        std::vector<uint32_t> next;
        std::vector<uint32_t> rows;
        std::vector<uint32_t> hashes;
    };

    struct Lookup {
        KeyMask compared_keys = 0;
        KeyMask build_nulls = 0;
        // nullptr: too many indexes, take all rows of the group.
        const HashIndex* index = nullptr;
    };

    // State of one prober.
    struct ProbeState {
        std::shared_ptr<NullAwareKeyIndex> owner;
        bool active = false;
        // NULL keys of each probe row, empty if there is no NULL.
        std::vector<KeyMask> null_masks;
        std::vector<std::vector<uint32_t>> key_hashes;
        std::unordered_map<KeyMask, const std::vector<Lookup>*> lookups;
        // Result of find_candidates().
        std::vector<uint32_t> candidates;
    };

    explicit NullAwareKeyIndex(const JoinHashTableItems& table_items);

    // Called once for each probe chunk. `null_array` tells which probe rows have a NULL key, nullptr if none has.
    void prepare_probe(const Columns& key_columns, size_t row_count, const uint8_t* null_array,
                       ProbeState* state) const;

    // Puts the build rows to be checked for a probe row into state->candidates.
    void find_candidates(size_t probe_row, ProbeState* state);

private:
    KeyMask _null_mask(const Columns& key_columns, size_t row) const;
    void _init_groups();
    const std::vector<Lookup>* _get_lookups(KeyMask probe_nulls);
    const HashIndex* _get_index(KeyMask build_nulls, KeyMask compared_keys);
    void _build_index(KeyMask build_nulls, KeyMask compared_keys, HashIndex* index) const;
    bool _equals(KeyMask compared_keys, uint32_t left, uint32_t right) const;
    size_t _group_size(KeyMask build_nulls) const;
    template <class F>
    void _for_each_row(KeyMask build_nulls, F&& f) const;

    const JoinHashTableItems& _table_items;
    // Keys that can be compared by hash value.
    KeyMask _hashable_keys = 0;
    KeyMask _all_keys = 0;
    bool _has_null_rows = false;

    // Protects the members below. An index does not change after it is built.
    std::mutex _mutex;
    bool _groups_ready = false;
    std::map<KeyMask, std::vector<uint32_t>> _null_groups;
    size_t _num_null_rows = 0;
    size_t _num_indexed_rows = 0;
    std::map<std::pair<KeyMask, KeyMask>, std::unique_ptr<HashIndex>> _indexes;
    std::map<KeyMask, std::unique_ptr<std::vector<Lookup>>> _lookups;
};

} // namespace starrocks
