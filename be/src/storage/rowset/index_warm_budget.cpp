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

#include "storage/rowset/index_warm_budget.h"

#include <algorithm>

#include "common/config_lake_fwd.h"
#include "common/config_staros_worker_fwd.h"
#include "io/seekable_input_stream.h"
#include "storage/storage_metrics.h"

namespace starrocks {

IndexWarmBudget* IndexWarmBudget::instance() {
    static IndexWarmBudget budget;
    return &budget;
}

size_t IndexWarmBudget::blocks_of(const io::SeekableInputStream& file, int64_t offset, size_t length) {
    if (length == 0) {
        return 0;
    }
#ifdef USE_STAROS
    const int64_t block_size = std::max<int64_t>(1, config::starlet_star_cache_block_size_bytes);
#else
    // starlet_star_cache_block_size_bytes exists only in StarOS builds; use its default.
    const int64_t block_size = 1 << 20;
#endif
    // The cache caches the physical file: a slice of a bundled file starts inside it.
    const int64_t begin = file.bundle_offset() + offset;
    const int64_t end = begin + static_cast<int64_t>(length);
    return static_cast<size_t>((end - 1) / block_size - begin / block_size + 1);
}

IndexWarmBudget::Reservation IndexWarmBudget::reserve(size_t blocks) {
    const int64_t limit = config::lake_scan_warm_index_max_urgent_blocks;
    if (limit <= 0 || blocks == 0) {
        return {};
    }
    std::lock_guard<std::mutex> l(_mutex);
    if (_held + static_cast<int64_t>(blocks) > limit) {
        reclaim_locked();
    }
    if (_held + static_cast<int64_t>(blocks) > limit) {
        StorageMetrics::instance()->lake_scan_warm_index_downgraded_blocks_total.increment(
                static_cast<int64_t>(blocks));
        return {.urgent = false, .blocks = 0};
    }
    _held += static_cast<int64_t>(blocks);
    return {.urgent = true, .blocks = blocks};
}

void IndexWarmBudget::track(const Reservation& reservation,
                            const StatusOr<std::shared_ptr<io::CacheWarmHandle>>& handle) {
    if (reservation.blocks == 0) {
        return;
    }
    size_t keep = 0;
    if (handle.ok() && *handle != nullptr) {
        keep = std::min(reservation.blocks, (*handle)->pending_blocks());
    }
    std::lock_guard<std::mutex> l(_mutex);
    _held -= static_cast<int64_t>(reservation.blocks - keep);
    if (keep > 0) {
        _entries.push_back(Entry{*handle, keep});
    }
}

void IndexWarmBudget::reclaim() {
    std::lock_guard<std::mutex> l(_mutex);
    reclaim_locked();
}

void IndexWarmBudget::reclaim_locked() {
    size_t kept = 0;
    for (auto& entry : _entries) {
        size_t pending = 0;
        if (auto handle = entry.handle.lock(); handle != nullptr) {
            pending = std::min(entry.blocks, handle->pending_blocks());
        }
        _held -= static_cast<int64_t>(entry.blocks - pending);
        if (pending > 0) {
            entry.blocks = pending;
            _entries[kept++] = std::move(entry);
        }
    }
    _entries.resize(kept);
}

int64_t IndexWarmBudget::held_blocks() const {
    std::lock_guard<std::mutex> l(_mutex);
    return _held;
}

size_t IndexWarmBudget::tracked_handles() const {
    std::lock_guard<std::mutex> l(_mutex);
    return _entries.size();
}

} // namespace starrocks
