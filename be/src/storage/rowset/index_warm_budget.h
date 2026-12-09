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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

#include "common/statusor.h"

namespace starrocks {

namespace io {
class CacheWarmHandle;
class SeekableInputStream;
} // namespace io

// The cache blocks the index warming of the lake query scans of a node may have in flight as urgent, all scans
// together (lake_scan_warm_index_max_urgent_blocks; 0 means no limit). An urgent warm is scheduled ahead of
// read-ahead and outside its limit, so without this a scan that warms many index pages delays the data reads of every
// scan on the node.
//
// A warm asks for its blocks with reserve() before it calls warm_cache_async(): urgent if the node has room for all
// of them, otherwise not urgent, as read-ahead. It then hands what it reserved to its handle with track(). The blocks
// stay reserved while the handle has fills pending: a reserve() that finds no room first gives back those of handles
// that finished or were dropped, and the blocks a handle no longer waits for.
class IndexWarmBudget {
public:
    struct Reservation {
        // Whether the warm is to be urgent.
        bool urgent = true;
        // The blocks reserved for it: 0 for a warm that is not urgent, and while there is no limit.
        size_t blocks = 0;
    };

    static IndexWarmBudget* instance();

    // The cache blocks [offset, offset + length) of |file| spans, as the cache aligns them.
    static size_t blocks_of(const io::SeekableInputStream& file, int64_t offset, size_t length);

    // Reserves |blocks| for an urgent warm. A warm that does not fit reserves nothing and is not urgent; its blocks are
    // counted (lake_scan_warm_index_downgraded_blocks_total).
    Reservation reserve(size_t blocks);
    // Hands |reservation| over to the handle of the warm: the blocks it has pending, up to those reserved, stay
    // reserved until they are filled or the handle is dropped; the others are given back now, and all of them if the
    // warm failed.
    void track(const Reservation& reservation, const StatusOr<std::shared_ptr<io::CacheWarmHandle>>& handle);

    // Gives back the blocks of the tracked handles that finished or were dropped, and those they no longer wait for.
    void reclaim();

    int64_t held_blocks() const;
    size_t tracked_handles() const;

private:
    struct Entry {
        std::weak_ptr<io::CacheWarmHandle> handle;
        size_t blocks;
    };

    void reclaim_locked();

    mutable std::mutex _mutex;
    int64_t _held = 0;
    std::vector<Entry> _entries;
};

} // namespace starrocks
