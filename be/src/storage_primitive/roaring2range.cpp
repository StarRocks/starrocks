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

#include "storage_primitive/roaring2range.h"

#include <algorithm>

#include "common/config_rowset_fwd.h"
#include "roaring/containers/containers.h"

namespace starrocks {

namespace {

// The container walk in this file reads CRoaring internals from roaring/containers/containers.h, not its public API:
//   - the roaring_array_t of a bitmap (high_low_container: size, keys, typecodes, containers);
//   - container_unwrap_shared, for containers shared by copy-on-write;
//   - run_container_t (n_runs, runs[].value, runs[].length), array_container_t (cardinality, array) and
//     bitset_container_t (words).
// Checked against CRoaring 4.2.1. When upgrading CRoaring, check these again: a renamed field breaks the build, a
// changed meaning fails roaring2range_test, which compares the walk with roaring2range_general on random bitmaps.
// config::enable_roaring_container_walk=false sends roaring2range back to the public iterator without a rebuild.

// The CAST_* macros name the container types unqualified.
using namespace roaring::internal;

// Calls |on_run(begin, end)| for every maximal run [begin, end) of set rows inside each container, ascending, starting
// at the first row >= |start|. Runs of neighbouring containers or words are not merged here. Stops once |on_run|
// returns false.
template <typename OnRun>
void for_each_container_run(const Roaring& roaring, uint32_t start, OnRun&& on_run) {
    const roaring::api::roaring_array_t& ra = roaring.roaring.high_low_container;
    const uint16_t start_key = start >> 16;
    for (int32_t i = 0; i < ra.size; ++i) {
        if (ra.keys[i] < start_key) {
            continue;
        }
        uint8_t type = ra.typecodes[i];
        const container_t* c = container_unwrap_shared(ra.containers[i], &type);
        const uint32_t base = static_cast<uint32_t>(ra.keys[i]) << 16;
        // the first value inside this container to report
        const uint32_t lo = ra.keys[i] == start_key ? (start & 0xFFFF) : 0;
        if (type == RUN_CONTAINER_TYPE) {
            const run_container_t* rc = const_CAST_run(c);
            for (int32_t j = 0; j < rc->n_runs; ++j) {
                const uint32_t end = static_cast<uint32_t>(rc->runs[j].value) + rc->runs[j].length + 1;
                if (end <= lo) {
                    continue;
                }
                if (!on_run(base + std::max<uint32_t>(rc->runs[j].value, lo), base + end)) {
                    return;
                }
            }
        } else if (type == ARRAY_CONTAINER_TYPE) {
            const array_container_t* ac = const_CAST_array(c);
            const uint16_t* values = ac->array;
            const int32_t n = ac->cardinality;
            int32_t j = std::lower_bound(values, values + n, static_cast<uint16_t>(lo)) - values;
            while (j < n) {
                int32_t k = j + 1;
                while (k < n && values[k] == values[k - 1] + 1) {
                    ++k;
                }
                if (!on_run(base + values[j], base + values[k - 1] + 1)) {
                    return;
                }
                j = k;
            }
        } else {
            DCHECK_EQ(type, BITSET_CONTAINER_TYPE);
            const uint64_t* words = const_CAST_bitset(c)->words;
            uint32_t w = lo >> 6;
            uint64_t x = words[w] & (~0ULL << (lo & 63));
            while (true) {
                while (x != 0) {
                    const int b = __builtin_ctzll(x);
                    // every bit from 0 up to the end of this run is set in y, so the first zero of y ends the run
                    const uint64_t y = x | (x - 1);
                    const int e = ~y == 0 ? 64 : __builtin_ctzll(~y);
                    if (!on_run(base + (w << 6) + b, base + (w << 6) + e)) {
                        return;
                    }
                    x = e == 64 ? 0 : x & (~0ULL << e);
                }
                if (++w == BITSET_CONTAINER_SIZE_IN_WORDS) {
                    break;
                }
                x = words[w];
            }
        }
    }
}

} // namespace

SparseRange<> roaring2range(const Roaring& roaring) {
    if (!config::enable_roaring_container_walk) {
        return roaring2range_general(roaring);
    }
    SparseRange<> range;
    bool pending = false;
    uint32_t from = 0;
    uint32_t to = 0;
    for_each_container_run(roaring, 0, [&](uint32_t b, uint32_t e) {
        if (pending && b == to) {
            to = e;
        } else {
            if (pending) {
                range.add(Range<>(from, to));
            }
            from = b;
            to = e;
            pending = true;
        }
        return true;
    });
    if (pending) {
        range.add(Range<>(from, to));
    }
    return range;
}

SparseRange<> roaring2range(const Roaring& roaring, uint32_t start, uint32_t size) {
    if (!config::enable_roaring_container_walk) {
        return roaring2range_general(roaring, start, size);
    }
    SparseRange<> range;
    if (size == 0) {
        return range;
    }
    // invariant: a pending range is shorter than |size|, the rows still to report
    bool pending = false;
    uint32_t from = 0;
    uint32_t to = 0;
    for_each_container_run(roaring, start, [&](uint32_t b, uint32_t e) {
        if (pending && b == to) {
            to = e;
        } else {
            if (pending) {
                range.add(Range<>(from, to));
                size -= to - from;
            }
            from = b;
            to = e;
            pending = true;
        }
        if (to - from >= size) {
            range.add(Range<>(from, from + size));
            pending = false;
            return false;
        }
        return true;
    });
    if (pending) {
        range.add(Range<>(from, to));
    }
    return range;
}

} // namespace starrocks
