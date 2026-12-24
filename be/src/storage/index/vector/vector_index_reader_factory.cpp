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

#ifdef WITH_TENANN
#include "storage/index/vector/vector_index_reader_factory.h"

#include <boost/algorithm/string/predicate.hpp>

#include "base/testutil/sync_point.h"
#include "common/config_vector_index_fwd.h"
#include "common/runtime_profile.h"
#include "fs/fs.h"
#include "fs/fs_util.h"
#include "storage/index/vector/tenann/tenann_index_utils.h"
#include "storage/index/vector/tenann_index_reader.h"
#include "storage/index/vector/vector_index_cache.h"
#include "storage/index/vector/vector_index_file_footer.h"
#include "storage/index/vector/vector_index_reader.h"
#include "storage_primitive/storage_stats.h"

namespace starrocks {

namespace {

// Whether the .vi of `file_size` bytes holds an index to load: not when it is incomplete (an interrupted write) or the
// empty-index mark.
StatusOr<bool> vector_index_file_usable(RandomAccessFile* file, const std::string& path, uint64_t file_size,
                                        OlapReaderStatistics& stats) {
    TEST_SYNC_POINT("VectorIndexReaderFactory::check_vector_index_file");
    VectorIndexFileState file_state;
    {
        SCOPED_RAW_TIMER(&stats.vector_index_file_open_ns);
        ASSIGN_OR_RETURN(file_state, check_vector_index_file(file, file_size));
    }
    if (file_state == VectorIndexFileState::kIncomplete) {
        // Empty, too short for an index, or its footer does not match its size: an interrupted write. Scan without it,
        // as for a .vi that is not built yet.
        LOG_EVERY_N(WARNING, 1000) << "incomplete vector index file, falling back to brute force: " << path
                                   << ", size=" << file_size;
        return false;
    }
    return file_state != VectorIndexFileState::kEmptyMark;
}

} // namespace

StatusOr<VectorIndexReaderProbeResult> VectorIndexReaderFactory::probe(
        FileInfo vi_file, const std::shared_ptr<TabletIndex>& tablet_index,
        const std::map<std::string, std::string>& query_params, VectorIndexReaderInitOptions options) {
    ASSIGN_OR_RETURN(auto meta, get_vector_meta(tablet_index, query_params));

    const std::string& index_path = vi_file.path;
    const bool async_load_on_miss = config::enable_vector_index_cache_async_load_on_miss &&
                                    _vector_index_cache.capacity() > 0 && !options.refine_distance;

    // Never waits here: a query that turns out not to need this index must not wait for another query loading
    // it. Under the synchronous load, load() waits instead.
    VectorIndexCacheProbeResult probe;
    {
        SCOPED_RAW_TIMER(&options.stats.vector_index_cache_lookup_ns);
        probe = _vector_index_cache.ProbeForQuery(tenann::CacheKey(index_path), /*wait_for_loading=*/false);
    }
    if (probe.state == VectorIndexCacheProbeState::kLoading && async_load_on_miss) {
        ++options.stats.vector_index_cache_miss_count;
        return VectorIndexReaderProbeResult{};
    }

    // A miss: check that the .vi exists, so load() never meets a .vi that is not built. A query already loading it
    // has checked that.
    bool check_footer = false;
    if (probe.state == VectorIndexCacheProbeState::kMiss) {
        std::unique_ptr<RandomAccessFile> index_file;
        uint64_t file_size = 0;
        {
            SCOPED_RAW_TIMER(&options.stats.vector_index_file_open_ns);
            if (vi_file.fs != nullptr) {
                auto file_or = vi_file.fs->new_random_access_file(index_path);
                if (!file_or.ok()) {
                    if (file_or.status().is_not_found()) {
                        return VectorIndexReaderProbeResult{};
                    }
                    return file_or.status();
                }
                index_file = std::move(file_or).value();
            } else {
                if (!fs::path_exist(index_path)) {
                    return VectorIndexReaderProbeResult{};
                }
                ASSIGN_OR_RETURN(index_file, fs::new_random_access_file(index_path));
            }
<<<<<<< HEAD
            ASSIGN_OR_RETURN(file_size, index_file->get_size());
=======
            // Object stores open lazily, so an async .vi that is not built yet surfaces as NotFound here.
            auto size_or = index_file->get_size();
            if (!size_or.ok()) {
                if (size_or.status().is_not_found()) {
                    return VectorIndexReaderProbeResult{};
                }
                return size_or.status();
            }
            file_size = size_or.value();
>>>>>>> 236ea6d ([Enhancement] Read the vector index only when the filtered candidates need the ANN search (#88004))
        }
        vi_file.size = file_size;
        // Checking the footer reads the .vi, so it is left to load(): a query whose candidates do not need the
        // search never reads it. The async load reads the index right away, so it checks the footer first.
        if (async_load_on_miss) {
            ASSIGN_OR_RETURN(bool usable,
                             vector_index_file_usable(index_file.get(), index_path, file_size, options.stats));
            if (!usable) {
                return VectorIndexReaderProbeResult{};
            }
        } else {
            check_footer = true;
        }
    }

    bool user_set_ef = false;
    for (const auto& entry : query_params) {
        if (boost::iequals(entry.first, index::vector::EF_SEARCH)) {
            user_set_ef = true;
            break;
        }
    }
    apply_adaptive_ef_search(&meta, options.segment_num_rows, options.query_k, user_set_ef);

    if (probe.state != VectorIndexCacheProbeState::kReady && !async_load_on_miss) {
        // A miss, or another query loading it: reading it, or waiting for that query, is left to load().
        return VectorIndexReaderProbeResult{
                .state = VectorIndexReaderInitResult::kReady,
                .pending = VectorIndexPendingLoad{
                        .meta = std::move(meta), .vi_file = std::move(vi_file), .check_footer = check_footer}};
    }
    // A hit only opens a searcher on the entry; a miss under the async load schedules the load and falls back.
    std::shared_ptr<VectorIndexReader> reader =
            std::make_shared<TenANNReader>(_vector_index_cache, async_load_on_miss, std::move(probe.handle));
    ASSIGN_OR_RETURN(auto state, reader->init_searcher(std::move(meta), vi_file, options.stats));
    if (state == VectorIndexReaderInitResult::kFallback) {
        return VectorIndexReaderProbeResult{};
    }
    return VectorIndexReaderProbeResult{.state = state, .reader = std::move(reader)};
}

StatusOr<VectorIndexReaderCreateResult> VectorIndexReaderFactory::load(VectorIndexPendingLoad pending,
                                                                       OlapReaderStatistics& stats) {
    if (pending.check_footer) {
        const FileInfo& vi_file = pending.vi_file;
        DCHECK(vi_file.size.has_value());
        std::unique_ptr<RandomAccessFile> index_file;
        {
            SCOPED_RAW_TIMER(&stats.vector_index_file_open_ns);
            // Opened with the size probe() got, so an object store asks for it again no more than the load does.
            if (vi_file.fs != nullptr) {
                ASSIGN_OR_RETURN(index_file, vi_file.fs->new_random_access_file(vi_file));
            } else {
                ASSIGN_OR_RETURN(index_file, fs::new_random_access_file(vi_file.path));
            }
        }
        ASSIGN_OR_RETURN(bool usable, vector_index_file_usable(index_file.get(), vi_file.path, *vi_file.size, stats));
        if (!usable) {
            return VectorIndexReaderCreateResult{};
        }
    }
    std::shared_ptr<VectorIndexReader> reader =
            std::make_shared<TenANNReader>(_vector_index_cache, /*async_load_on_miss=*/false);
    ASSIGN_OR_RETURN(auto state, reader->init_searcher(std::move(pending.meta), pending.vi_file, stats));
    if (state == VectorIndexReaderInitResult::kFallback) {
        return VectorIndexReaderCreateResult{};
    }
    return VectorIndexReaderCreateResult{.state = state, .reader = std::move(reader)};
}

StatusOr<VectorIndexReaderCreateResult> VectorIndexReaderFactory::create_and_init(
        FileInfo vi_file, const std::shared_ptr<TabletIndex>& tablet_index,
        const std::map<std::string, std::string>& query_params, VectorIndexReaderInitOptions options) {
    OlapReaderStatistics& stats = options.stats;
    ASSIGN_OR_RETURN(auto probed, probe(std::move(vi_file), tablet_index, query_params, options));
    if (probed.pending.has_value()) {
        return load(std::move(*probed.pending), stats);
    }
    return VectorIndexReaderCreateResult{.state = probed.state, .reader = std::move(probed.reader)};
}

} // namespace starrocks
#endif
