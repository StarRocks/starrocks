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

#include <map>
#include <memory>
#include <optional>
#include <string>

#include "common/statusor.h"
#include "fs/fs.h"
#include "vector_index_reader.h"

namespace starrocks {

struct OlapReaderStatistics;
class TabletIndex;
class VectorIndexCache;

#ifdef WITH_TENANN

struct VectorIndexReaderInitOptions {
    size_t segment_num_rows = 0;
    int query_k = 0;
    bool refine_distance = false;
    // Required. SegmentReadOptions rejects a null stats pointer before creating an iterator.
    OlapReaderStatistics& stats;
};

struct VectorIndexReaderCreateResult {
    VectorIndexReaderInitResult state = VectorIndexReaderInitResult::kFallback;
    std::shared_ptr<VectorIndexReader> reader;
};

// A .vi that exists but is not in the cache: what load() needs to read it.
struct VectorIndexPendingLoad {
    tenann::IndexMeta meta;
    FileInfo vi_file;
    // probe() opened the .vi but did not read its footer: load() checks it before reading the index.
    bool check_footer = false;
};

// What probe() learns without reading the .vi. kReady holds either an opened reader (a cache hit, or a miss under
// the async load, which never blocks) or a pending load; kFallback means the query cannot use this index.
struct VectorIndexReaderProbeResult {
    VectorIndexReaderInitResult state = VectorIndexReaderInitResult::kFallback;
    std::shared_ptr<VectorIndexReader> reader;
    std::optional<VectorIndexPendingLoad> pending;
};

// Binds reader creation to the SR-owned cache. create_and_init returns either a
// fully initialized reader (kReady) or a null reader with kFallback.
class VectorIndexReaderFactory {
public:
    explicit VectorIndexReaderFactory(VectorIndexCache& vector_index_cache) : _vector_index_cache(vector_index_cache) {}

    // Every reader this factory opens is a TenANNReader, whose HNSW and IVF searchers take an IdFilter (a faiss
    // IDSelector): a residual predicate can restrict the search to its candidates.
    static constexpr bool supports_efficient_filtered_search() { return true; }

    // Decides whether this index can serve the query without reading it: looks it up in the cache and, on a miss,
    // opens the .vi for its size. Falls back when the .vi is not built yet, or is being loaded in the background for
    // the async load. Does not wait for another query's load. Under the async load it also checks the footer of the
    // .vi, which it is about to read, and falls back when the .vi is incomplete or marks a segment without an index.
    StatusOr<VectorIndexReaderProbeResult> probe(FileInfo vi_file, const std::shared_ptr<TabletIndex>& tablet_index,
                                                 const std::map<std::string, std::string>& query_params,
                                                 VectorIndexReaderInitOptions options);

    // Reads a probed index into the cache, or waits for another query reading it, and opens a searcher on it.
    // Checks the footer of the .vi first when probe() opened it, and falls back when the .vi is incomplete or marks
    // a segment without an index. Falls back too when the wait for another query times out.
    StatusOr<VectorIndexReaderCreateResult> load(VectorIndexPendingLoad pending, OlapReaderStatistics& stats);

    // probe(), then load() when the index is not in memory yet.
    StatusOr<VectorIndexReaderCreateResult> create_and_init(FileInfo vi_file,
                                                            const std::shared_ptr<TabletIndex>& tablet_index,
                                                            const std::map<std::string, std::string>& query_params,
                                                            VectorIndexReaderInitOptions options);

private:
    VectorIndexCache& _vector_index_cache;
};

#endif

} // namespace starrocks
