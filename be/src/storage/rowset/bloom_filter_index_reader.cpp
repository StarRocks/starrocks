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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bloom_filter_index_reader.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "storage/rowset/bloom_filter_index_reader.h"

#include <bthread/sys_futex.h>

#include <algorithm>
#include <limits>
#include <memory>

#include "cache/mem_cache/page_cache.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "common/bloom_filter.h"
#include "gutil/strings/substitute.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_env.h"
#include "storage/chunk_helper.h"
#include "storage/types.h"
#include "storage_primitive/storage_stats.h"

namespace starrocks {

BloomFilterIndexReader::BloomFilterIndexReader() {
    MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->bloom_filter_index_mem_tracker(),
                             sizeof(BloomFilterIndexReader));
}

BloomFilterIndexReader::~BloomFilterIndexReader() {
    MEM_TRACKER_SAFE_RELEASE(RuntimeEnv::GetInstance()->bloom_filter_index_mem_tracker(), mem_usage());
}

StatusOr<bool> BloomFilterIndexReader::load(const IndexReadOptions& opts, const BloomFilterIndexPB& meta) {
    return success_once(_load_once, [&]() {
        Status st = _do_load(opts, meta);
        if (st.ok()) {
            MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->bloom_filter_index_mem_tracker(),
                                     mem_usage() - sizeof(BloomFilterIndexReader));
        } else {
            _reset();
        }
        return st;
    });
}

Status BloomFilterIndexReader::_do_load(const IndexReadOptions& opts, const BloomFilterIndexPB& meta) {
    _typeinfo = get_type_info(TYPE_VARCHAR);
    _algorithm = meta.algorithm();
    _hash_strategy = meta.hash_strategy();
    const IndexedColumnMetaPB& bf_index_meta = meta.bloom_filter();
    _bloom_filter_reader = std::make_unique<IndexedColumnReader>(bf_index_meta);
    RETURN_IF_ERROR(_bloom_filter_reader->load(opts));
    return Status::OK();
}

void BloomFilterIndexReader::_reset() {
    _typeinfo.reset();
    _algorithm = BLOCK_BLOOM_FILTER;
    _hash_strategy = HASH_MURMUR3_X64_64;
    _bloom_filter_reader.reset();
}

Status BloomFilterIndexReader::new_iterator(const IndexReadOptions& opts,
                                            std::unique_ptr<BloomFilterIndexIterator>* iterator) {
    std::unique_ptr<IndexedColumnIterator> bf_iter;
    RETURN_IF_ERROR(_bloom_filter_reader->new_iterator(opts, &bf_iter));
    iterator->reset(new BloomFilterIndexIterator(this, std::move(bf_iter)));
    if (opts.prefetch_bloom_filter_pages && opts.read_file != nullptr) {
        (*iterator)->enable_prefetch(opts.read_file, opts.use_page_cache, opts.stats);
    }
    return Status::OK();
}

Status BloomFilterIndexIterator::read_bloom_filter(rowid_t ordinal, std::unique_ptr<BloomFilter>* bf) {
    if (_prefetch_read < _prefetch_pages.size()) {
        // Keep the window of prefetched pages ahead of the page this filter is in.
        _page_of_ordinal.clear();
        if (_reader->_bloom_filter_reader->data_pages_of_ordinals(ordinal, ordinal + 1, 1, &_page_of_ordinal) &&
            !_page_of_ordinal.empty()) {
            while (_prefetch_read < _prefetch_pages.size() &&
                   _prefetch_pages[_prefetch_read].offset < _page_of_ordinal[0].offset) {
                _prefetch_read++;
            }
            _prefetch_until(std::min(_prefetch_pages.size(), _prefetch_read + _max_prefetch_pages));
        }
    }
    auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
    RETURN_IF_ERROR(_bloom_filter_iter->seek_to_ordinal(ordinal));
    size_t num_to_read = 1;
    size_t num_read = num_to_read;
    RETURN_IF_ERROR(_bloom_filter_iter->next_batch(&num_read, column.get()));
    // Hard check (not just a debug DCHECK): seeking to exactly num_values() is a
    // legal past-the-last seek that yields num_read == 0 at EOF. Reading
    // viewer.value(0) on the empty column would then be an out-of-bounds read.
    // Returning an error lets ColumnReader::bloom_filter degrade to no-pruning
    // instead of crashing when an ordinal has no backing bloom filter.
    if (num_read != num_to_read) {
        return Status::Corruption(strings::Substitute("bloom filter ordinal $0 has no value (read $1 of $2)", ordinal,
                                                      num_read, num_to_read));
    }

    ColumnViewer<TYPE_VARCHAR> viewer(std::move(column));
    auto value = viewer.value(0);
    // construct bloom filter
    RETURN_IF_ERROR(BloomFilter::create(_reader->_algorithm, bf));

    RETURN_IF_ERROR((*bf)->init(value.data, value.size, _reader->_hash_strategy));
    return Status::OK();
}

void BloomFilterIndexIterator::prefetch_bloom_filters(const std::set<int32_t>& ordinals) {
    _prefetch_pages.clear();
    _prefetch_next = 0;
    _prefetch_read = 0;
    if (_prefetch_file == nullptr || ordinals.empty()) {
        return;
    }
    // The pages of each run of consecutive ordinals, in file order: the writer writes the filters in ordinal order.
    std::vector<PagePointer> pages;
    for (auto it = ordinals.begin(); it != ordinals.end();) {
        const auto from = static_cast<ordinal_t>(*it);
        auto to = from + 1;
        for (++it; it != ordinals.end() && static_cast<ordinal_t>(*it) == to; ++it) {
            ++to;
        }
        if (!_reader->_bloom_filter_reader->data_pages_of_ordinals(from, to, std::numeric_limits<size_t>::max(),
                                                                   &pages)) {
            return;
        }
    }
    // Two runs may end and start in the same page.
    pages.erase(std::unique(pages.begin(), pages.end(),
                            [](const PagePointer& a, const PagePointer& b) { return a.offset == b.offset; }),
                pages.end());
    // A single page gains nothing: the read fetches it at once.
    if (pages.size() <= 1) {
        return;
    }
    _prefetch_pages = std::move(pages);
    _prefetch_until(std::min(_prefetch_pages.size(), _max_prefetch_pages));
}

void BloomFilterIndexIterator::_prefetch_until(size_t end) {
    if (end <= _prefetch_next) {
        return;
    }
    auto* cache = _prefetch_use_page_cache ? StoragePageCache::instance() : nullptr;
    // The run of pages next to each other in the file not asked for yet: [begin, end), |run_pages| pages.
    uint64_t run_begin = 0;
    uint64_t run_end = 0;
    int64_t run_pages = 0;
    for (; _prefetch_next < end; _prefetch_next++) {
        const auto& page = _prefetch_pages[_prefetch_next];
        if (page.size == 0) {
            continue;
        }
        if (cache != nullptr && cache->available()) {
            PageCacheHandle handle;
            if (cache->lookup(_prefetch_file->page_cache_key(page.offset), &handle)) {
                continue;
            }
        }
        if (run_pages > 0 && page.offset == run_end) {
            run_end += page.size;
            run_pages++;
            continue;
        }
        if (run_pages > 0 && !_prefetch_range(run_begin, run_end - run_begin, run_pages)) {
            _prefetch_pages.clear();
            return;
        }
        run_begin = page.offset;
        run_end = page.offset + page.size;
        run_pages = 1;
    }
    if (run_pages > 0 && !_prefetch_range(run_begin, run_end - run_begin, run_pages)) {
        _prefetch_pages.clear();
    }
}

bool BloomFilterIndexIterator::_prefetch_range(uint64_t offset, uint64_t length, int64_t pages) {
    auto handle_or = _prefetch_file->warm_cache_async(static_cast<int64_t>(offset), length, true /* urgent */);
    if (!handle_or.ok()) {
        VLOG(2) << "stop prefetching the bloom filter pages of " << _prefetch_file->filename() << ": "
                << handle_or.status();
        return false;
    }
    if (_prefetch_stats != nullptr) {
        _prefetch_stats->bloom_filter_index_prefetch_pages += pages;
        _prefetch_stats->bloom_filter_index_prefetch_blocks += static_cast<int64_t>((*handle_or)->submitted_blocks());
    }
    _prefetch_handles.emplace_back(std::move(handle_or).value());
    return true;
}

} // namespace starrocks
