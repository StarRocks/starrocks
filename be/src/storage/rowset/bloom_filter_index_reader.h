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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bloom_filter_index_reader.h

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

#pragma once

#include <map>
#include <memory>
#include <set>
#include <vector>

#include "base/concurrency/once.h"
#include "common/status.h"
#include "gen_cpp/segment.pb.h"
#include "io/seekable_input_stream.h"
#include "storage/rowset/indexed_column_reader.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

class TypeInfo;

class BloomFilterIndexIterator;
class FileSystem;
class IndexedColumnReader;
class IndexedColumnIterator;
class BloomFilter;
struct OlapReaderStatistics;

class BloomFilterIndexReader {
    friend class BloomFilterIndexIterator;

public:
    BloomFilterIndexReader();
    ~BloomFilterIndexReader();

    // Multiple callers may call this method concurrently, but only the first one
    // can load the data, the others will wait until the first one finished loading
    // data.
    //
    // Return true if the index data was successfully loaded by the caller, false if
    // the data was loaded by another caller.
    StatusOr<bool> load(const IndexReadOptions& opts, const BloomFilterIndexPB& meta);

    // create a new column iterator.
    // REQUIRES: the index data has been successfully `load()`ed into memory.
    Status new_iterator(const IndexReadOptions& opts, std::unique_ptr<BloomFilterIndexIterator>* iterator);

    const TypeInfoPtr& type_info() const { return _typeinfo; }

    bool loaded() const { return invoked(_load_once); }

    size_t mem_usage() const {
        size_t size = sizeof(BloomFilterIndexReader);
        if (_bloom_filter_reader != nullptr) {
            size += _bloom_filter_reader->mem_usage();
        }
        return size;
    }

private:
    Status _do_load(const IndexReadOptions& opts, const BloomFilterIndexPB& meta);

    void _reset();

    OnceFlag _load_once;
    TypeInfoPtr _typeinfo;
    BloomFilterAlgorithmPB _algorithm = BLOCK_BLOOM_FILTER;
    HashStrategyPB _hash_strategy = HASH_MURMUR3_X64_64;
    std::unique_ptr<IndexedColumnReader> _bloom_filter_reader;
};

class BloomFilterIndexIterator {
    friend class BloomFilterIndexReader;

public:
    // Read bloom filter at the given ordinal into `bf`.
    Status read_bloom_filter(rowid_t ordinal, std::unique_ptr<BloomFilter>* bf);

    // Asks the file the iterator reads to fetch, in the background, the filter pages that hold the bloom filters of
    // |ordinals|, so that the read_bloom_filter() calls that follow, in ordinal order, join those fetches instead of
    // waiting for one page after another. At most kMaxPrefetchBloomFilterPages pages are asked for ahead of the page
    // being read: each read_bloom_filter() asks for the pages that keep that many ahead. Pages next to each other in the
    // file are asked for together, a page the memory page cache holds is not asked for, and filters that all sit in
    // one page are not prefetched. Nothing here is required for correctness: the reads fetch whatever was not
    // prefetched. Does nothing unless IndexReadOptions::prefetch_bloom_filter_pages was set (lake_scan_warm_index).
    void prefetch_bloom_filters(const std::set<int32_t>& ordinals);

private:
    BloomFilterIndexIterator(BloomFilterIndexReader* reader, std::unique_ptr<IndexedColumnIterator> bf_iter)
            : _reader(reader), _bloom_filter_iter(std::move(bf_iter)) {}

    void enable_prefetch(io::SeekableInputStream* file, bool use_page_cache, OlapReaderStatistics* stats) {
        _prefetch_file = file;
        _prefetch_use_page_cache = use_page_cache;
        _prefetch_stats = stats;
    }
    // Filter pages asked for at most ahead of the page being read. A filter page is about 1 MB, a cache block: this
    // bounds the urgent cache fills one filter has in flight, so that they do not hold up the reads of the data pages.
    static constexpr size_t kMaxPrefetchBloomFilterPages = 16;

    // Asks for the pages of _prefetch_pages up to, but not including, |end|.
    void _prefetch_until(size_t end);
    // Starts filling [offset, offset + length), which holds |pages| filter pages. Returns false if the file refuses to
    // fill in the background.
    bool _prefetch_range(uint64_t offset, uint64_t length, int64_t pages);

    BloomFilterIndexReader* _reader;
    std::unique_ptr<IndexedColumnIterator> _bloom_filter_iter;

    io::SeekableInputStream* _prefetch_file = nullptr;
    bool _prefetch_use_page_cache = false;
    OlapReaderStatistics* _prefetch_stats = nullptr;
    // kMaxPrefetchBloomFilterPages; tests lower it.
    size_t _max_prefetch_pages = kMaxPrefetchBloomFilterPages;
    // The pages to read, in file order; the first _prefetch_next of them were asked for, and the one at _prefetch_read
    // is the page being read. Empty once the file refused to fill in the background.
    std::vector<PagePointer> _prefetch_pages;
    size_t _prefetch_next = 0;
    size_t _prefetch_read = 0;
    // Scratch for the page of the filter read_bloom_filter() reads.
    std::vector<PagePointer> _page_of_ordinal;
    // Kept until the iterator goes: dropping a handle withdraws the interest in a fill not started yet.
    std::vector<std::shared_ptr<io::CacheWarmHandle>> _prefetch_handles;
};

} // namespace starrocks
