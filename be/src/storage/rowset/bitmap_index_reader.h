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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bitmap_index_reader.h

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

#include <functional>
#include <memory>
#include <roaring/roaring.hh>
#include <unordered_set>
#include <vector>

#include "base/concurrency/once.h"
#include "column/column_helper.h"
#include "common/status.h"
#include "fs/fs.h"
#include "gen_cpp/segment.pb.h"
#include "io/seekable_input_stream.h"
#include "storage/rowset/indexed_column_reader.h"
#include "storage_primitive/bitmap_index_iterator.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

class FileSystem;
class TypeInfo;
class SegmentBitmapIndexIterator;
class IndexedColumnReader;
class IndexedColumnIterator;

using Roaring = roaring::Roaring;

class BitmapIndexReader {
public:
    BitmapIndexReader(int32_t gram_num = -1, bool owned_mem_tracker = true);
    ~BitmapIndexReader();

    // Load index data into memory.
    //
    // Multiple callers may call this method concurrently, but only the first one
    // can load the data, the others will wait until the first one finished loading
    // data.
    //
    // Return true if the index data was successfully loaded by the caller, false if
    // the data was loaded by another caller.
    StatusOr<bool> load(const IndexReadOptions& opts, const BitmapIndexPB& meta);

    // create a new column iterator. Client should delete returned iterator
    // REQUIRES: the index data has been successfully `load()`ed into memory.
    Status new_iterator(const IndexReadOptions& opts, BitmapIndexIterator** iterator);
    Status new_iterator(const IndexReadOptions& opts, SegmentBitmapIndexIterator** iterator);

    // REQUIRES: the index data has been successfully `load()`ed into memory.
    int64_t bitmap_nums() { return _bitmap_column_reader->num_values(); }

    int32_t gram_num() const { return _gram_num; }

    // REQUIRES: the index data has been successfully `load()`ed into memory. Known without loading the ngram index.
    int64_t ngram_bitmap_nums() const { return _ngram_bitmap_nums; }

    // Loads the roots of the ngram dictionary and of its bitmaps, which load() leaves to the first lookup that needs
    // them: only a wildcard query does, and the other lookups should not wait for their pages. Thread-safe; only the
    // first successful call reads anything. A no-op without an ngram index.
    // REQUIRES: the index data has been successfully `load()`ed into memory.
    Status load_ngram(const IndexReadOptions& opts);

    bool ngram_loaded() const { return invoked(_ngram_load_once); }

    // Called with the bytes load_ngram() adds to mem_usage(), so that the owner of the reader can count them as well.
    // Set before any lookup.
    void set_ngram_load_callback(std::function<void(size_t)> callback) { _on_ngram_load = std::move(callback); }

    const TypeInfoPtr& type_info() { return _typeinfo; }

    bool loaded() const { return invoked(_load_once); }

    size_t mem_usage() const {
        size_t size = sizeof(BitmapIndexReader);
        if (_dict_column_reader != nullptr) {
            size += _dict_column_reader->mem_usage();
        }
        if (_bitmap_column_reader != nullptr) {
            size += _bitmap_column_reader->mem_usage();
        }
        if (_ngram_dict_meta != nullptr) {
            size += _ngram_dict_meta->SpaceUsedLong() + _ngram_bitmap_meta->SpaceUsedLong();
        }
        // The ngram readers are set once, by load_ngram().
        if (ngram_loaded()) {
            if (_ngram_dict_column_reader != nullptr) {
                size += _ngram_dict_column_reader->mem_usage();
            }
            if (_ngram_bitmap_column_reader != nullptr) {
                size += _ngram_bitmap_column_reader->mem_usage();
            }
        }
        return size;
    }

private:
    friend class SegmentBitmapIndexIterator;

    void _reset();

    Status _do_load(const IndexReadOptions& opts, const BitmapIndexPB& meta);
    Status _do_load_ngram(const IndexReadOptions& opts);

    int32_t _gram_num;

    OnceFlag _load_once;
    OnceFlag _ngram_load_once;
    TypeInfoPtr _typeinfo;
    std::unique_ptr<IndexedColumnReader> _dict_column_reader;
    std::unique_ptr<IndexedColumnReader> _bitmap_column_reader;
    std::unique_ptr<IndexedColumnReader> _ngram_dict_column_reader;
    std::unique_ptr<IndexedColumnReader> _ngram_bitmap_column_reader;
    // The metas of the ngram columns, set by load() for load_ngram().
    std::unique_ptr<IndexedColumnMetaPB> _ngram_dict_meta;
    std::unique_ptr<IndexedColumnMetaPB> _ngram_bitmap_meta;
    int64_t _ngram_bitmap_nums = 0;
    std::function<void(size_t)> _on_ngram_load;
    bool _has_null = false;
    // if _owned_mem_tracker == false, means there is a parent class holding BitmapIndexReader and
    // the memory usage of BitmapIndexReader is tracked by the parent class.
    bool _owned_mem_tracker;
};

class SegmentBitmapIndexIterator : public BitmapIndexIterator {
public:
    using DictPredicate = std::function<StatusOr<ColumnPtr>(const Column&)>;

    // |opts| are the options the ngram iterators are created with, on the first lookup that needs them.
    SegmentBitmapIndexIterator(BitmapIndexReader* reader, const IndexReadOptions& opts,
                               std::unique_ptr<IndexedColumnIterator> dict_iter,
                               std::unique_ptr<IndexedColumnIterator> bitmap_iter, bool has_null, rowid_t num_bitmap,
                               std::shared_ptr<bool> file_missing = nullptr)
            : _reader(reader),
              _opts(opts),
              _dict_column_iter(std::move(dict_iter)),
              _bitmap_column_iter(std::move(bitmap_iter)),
              _has_null(has_null),
              _num_bitmap(num_bitmap),
              _file_missing(std::move(file_missing)) {}

    // Virtual so subclasses can hang extra owned state (e.g. a transient
    // BitmapIndexReader + RandomAccessFile backing an Index Delta Group
    // .idx file) and release it on destruction.
    ~SegmentBitmapIndexIterator() override = default;

    // User-declared destructor suppresses the implicit move members, so define
    // them explicitly; otherwise std::move() silently falls back to copy, which
    // is deleted because of the unique_ptr members below.
    SegmentBitmapIndexIterator(SegmentBitmapIndexIterator&&) = default;
    SegmentBitmapIndexIterator& operator=(SegmentBitmapIndexIterator&&) = default;
    SegmentBitmapIndexIterator(const SegmentBitmapIndexIterator&) = delete;
    SegmentBitmapIndexIterator& operator=(const SegmentBitmapIndexIterator&) = delete;

    bool has_null_bitmap() const override { return _has_null; }

    bool is_file_missing() const override { return _file_missing != nullptr && *_file_missing; }

    rowid_t num_dictionaries() const;

    Status seek_dict_by_ngram(const void* value, roaring::Roaring* roaring) const;

    StatusOr<Buffer<rowid_t>> filter_dict_by_predicate(const roaring::Roaring* rowids,
                                                       const std::function<bool(const Slice*)>& predicate) const;

    // used for test
    Status next_batch_ngram(rowid_t ordinal, size_t* n, Column* column) const;
    Status read_ngram_bitmap(rowid_t ordinal, Roaring* result) const;

    // Seek the dictionary to the first value that is >= the given value.
    //
    // Returns OK when such value exists. The seeked position can be retrieved
    // by `current_ordinal()`, *exact_match is set to indicate whether the
    // seeked value exactly matches `value` or not
    //
    // Returns NotFound when no such value exists (all values in dictionary < `value`).
    // Returns other error status otherwise.
    Status seek_dictionary(const void* value, bool* exact_match) override;

    StatusOr<Buffer<rowid_t>> seek_dictionary_by_predicate(const DictPredicate& predicate, const Slice& from_value,
                                                           size_t search_size);

    Status next_batch_dictionary(size_t* n, Column* column);

    // Read bitmap at the given ordinal into `result`.
    Status read_bitmap(rowid_t ordinal, Roaring* result) override;

    // Read and union all bitmaps in range [from, to) into `result`
    Status read_union_bitmap(rowid_t from, rowid_t to, Roaring* result) override;

    // Read and union all bitmaps in range into `result`.
    //
    // Roaring result;
    // for (size_t i = 0; i < range.size(); i++) {
    //     read_union_bitmap(range[i].begin(), range[i].end(), &result);
    // }
    Status read_union_bitmap(const SparseRange<>& range, Roaring* result) override;

    Status read_union_bitmap(const Buffer<rowid_t>& rowids, Roaring* result);

    rowid_t bitmap_nums() const override { return _num_bitmap; }

    rowid_t ngram_bitmap_nums() const {
        if (_reader != nullptr) {
            return _reader->ngram_bitmap_nums();
        }
        return 0;
    }

    rowid_t current_ordinal() const override { return _current_rowid; }

    // Fetches the pages through |file|, which must be the file the iterator reads, ahead of the reads. A page the memory
    // page cache holds is not fetched when |use_page_cache| is set, since the read takes it from there. Not set by
    // default: the iterator then prefetches nothing.
    // Whether prefetch_dictionary_page() and prefetch_bitmap_pages() may ask for anything.
    bool prefetch_enabled() const { return _prefetch_file != nullptr && !_prefetch_disabled; }

    void enable_prefetch(io::SeekableInputStream* file, bool use_page_cache, OlapReaderStatistics* stats) {
        _prefetch_file = file;
        _prefetch_use_page_cache = use_page_cache;
        _prefetch_stats = stats;
    }
    void prefetch_dictionary_page(const void* value) override;
    void prefetch_bitmap_pages(const SparseRange<>& ordinals) override;

private:
    // Bitmap pages asked for at most per prefetch_bitmap_pages() call: a long ordinal range is read one page after
    // another anyway, and its first pages are what the read waits for first.
    static constexpr size_t kMaxPrefetchBitmapPages = 64;
    // Pages a wildcard lookup asks for at most per step (the ngram dictionary, the ngram bitmaps, the dictionary of the
    // candidate terms). The prefetches are urgent, so they go ahead of the scan's own reads: a pattern whose candidate
    // terms span more dictionary pages than this matches many terms, reads them one after another anyway, and asks for
    // none of them.
    static constexpr size_t kMaxPrefetchWildcardPages = 8;

    // const, as are the lookups that ask for pages through it (seek_dict_by_ngram(), filter_dict_by_predicate()): the
    // prefetch state below is mutable.
    void _prefetch_page(const PagePointer& page) const;

    // Asks for the data pages of |column| that hold its entries at |ordinals| if there are |min_pages| or more of them
    // (fewer pages leave no read to overlap with): the first |max_pages| of them, or none if there are more and
    // |none_if_more| is set.
    void _prefetch_pages_of_ordinals(const IndexedColumnReader& column, const SparseRange<>& ordinals, size_t min_pages,
                                     size_t max_pages, bool none_if_more) const;

    // Loads the ngram index of the reader and creates the ngram iterators, once. Fails if the index has none.
    Status _init_ngram_iterators() const;

    // kMaxPrefetchBitmapPages; tests lower it, since an index with that many bitmap pages is too large for them.
    size_t _max_prefetch_bitmap_pages = kMaxPrefetchBitmapPages;
    // kMaxPrefetchWildcardPages; tests lower it.
    size_t _max_prefetch_wildcard_pages = kMaxPrefetchWildcardPages;

    BitmapIndexReader* _reader;
    IndexReadOptions _opts;
    std::unique_ptr<IndexedColumnIterator> _dict_column_iter;
    std::unique_ptr<IndexedColumnIterator> _bitmap_column_iter;
    // Created by _init_ngram_iterators().
    mutable std::unique_ptr<IndexedColumnIterator> _ngram_dict_column_iter;
    mutable std::unique_ptr<IndexedColumnIterator> _ngram_bitmap_column_iter;
    bool _has_null;
    rowid_t _num_bitmap;
    rowid_t _current_rowid{0};
    std::shared_ptr<bool> _file_missing;

    io::SeekableInputStream* _prefetch_file = nullptr;
    bool _prefetch_use_page_cache = false;
    OlapReaderStatistics* _prefetch_stats = nullptr;
    // Set once the file refuses to fill its cache in the background: it will not start to.
    mutable bool _prefetch_disabled = false;
    // Offsets of the pages already asked for: lookups of nearby values or ordinals often share a page.
    mutable std::unordered_set<uint64_t> _prefetched_pages;
    mutable std::vector<std::shared_ptr<io::CacheWarmHandle>> _prefetch_handles;
};

} // namespace starrocks
