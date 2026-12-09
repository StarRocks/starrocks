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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bitmap_index_reader.cpp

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

#include "storage/rowset/bitmap_index_reader.h"

#include <bthread/sys_futex.h>

#include <algorithm>
#include <memory>

#include "base/string/utf8.h"
#include "cache/mem_cache/page_cache.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "common/logging.h"
#include "exprs/function_context.h"
#include "exprs/like_predicate.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "storage/chunk_helper.h"
#include "storage/types.h"
#include "storage_primitive/bitmap_range_iterator.h"
#include "storage_primitive/range.h"

namespace starrocks {

using Roaring = roaring::Roaring;

BitmapIndexReader::BitmapIndexReader(int32_t gram_num, bool owned_mem_tracker)
        : _gram_num(gram_num), _owned_mem_tracker(owned_mem_tracker) {
    if (_owned_mem_tracker) {
        MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->bitmap_index_mem_tracker(), sizeof(BitmapIndexReader));
    }
}

BitmapIndexReader::~BitmapIndexReader() {
    if (_owned_mem_tracker) {
        MEM_TRACKER_SAFE_RELEASE(RuntimeEnv::GetInstance()->bitmap_index_mem_tracker(), mem_usage());
    }
}

StatusOr<bool> BitmapIndexReader::load(const IndexReadOptions& opts, const BitmapIndexPB& meta) {
    return success_once(_load_once, [&]() {
        Status st = _do_load(opts, meta);
        if (st.ok()) {
            if (_owned_mem_tracker) {
                MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->bitmap_index_mem_tracker(),
                                         mem_usage() - sizeof(BitmapIndexReader));
            }
        } else {
            _reset();
        }
        return st;
    });
}

void BitmapIndexReader::_reset() {
    _typeinfo.reset();
    _dict_column_reader.reset();
    _bitmap_column_reader.reset();
    _ngram_bitmap_column_reader.reset();
    _ngram_dict_column_reader.reset();
    _ngram_dict_meta.reset();
    _ngram_bitmap_meta.reset();
    _ngram_bitmap_nums = 0;
    _has_null = false;
}

Status BitmapIndexReader::_do_load(const IndexReadOptions& opts, const BitmapIndexPB& meta) {
    _typeinfo = get_type_info(TYPE_VARCHAR);
    const IndexedColumnMetaPB& dict_meta = meta.dict_column();
    const IndexedColumnMetaPB& bitmap_meta = meta.bitmap_column();
    _has_null = meta.has_null();
    _dict_column_reader = std::make_unique<IndexedColumnReader>(dict_meta);
    _bitmap_column_reader = std::make_unique<IndexedColumnReader>(bitmap_meta);
    RETURN_IF_ERROR(_dict_column_reader->load(opts));
    RETURN_IF_ERROR(_bitmap_column_reader->load(opts));
    // The ngram columns are loaded by load_ngram(), on the first lookup that needs them.
    _ngram_dict_column_reader = nullptr;
    _ngram_bitmap_column_reader = nullptr;
    if (meta.has_ngram_dict_column() && meta.has_ngram_bitmap_column()) {
        _ngram_dict_meta = std::make_unique<IndexedColumnMetaPB>(meta.ngram_dict_column());
        _ngram_bitmap_meta = std::make_unique<IndexedColumnMetaPB>(meta.ngram_bitmap_column());
        _ngram_bitmap_nums = meta.ngram_bitmap_column().num_values();
    }
    return Status::OK();
}

Status BitmapIndexReader::load_ngram(const IndexReadOptions& opts) {
    if (_ngram_dict_meta == nullptr) {
        return Status::OK();
    }
    return success_once(_ngram_load_once, [&]() { return _do_load_ngram(opts); }).status();
}

Status BitmapIndexReader::_do_load_ngram(const IndexReadOptions& opts) {
    auto dict_reader = std::make_unique<IndexedColumnReader>(*_ngram_dict_meta);
    auto bitmap_reader = std::make_unique<IndexedColumnReader>(*_ngram_bitmap_meta);
    RETURN_IF_ERROR(dict_reader->load(opts));
    RETURN_IF_ERROR(bitmap_reader->load(opts));
    _ngram_dict_column_reader = std::move(dict_reader);
    _ngram_bitmap_column_reader = std::move(bitmap_reader);
    // mem_usage() counts the readers once load_ngram() returns. Whoever releases mem_usage() on destruction has
    // consumed it after load(): this reader for the bitmap index tracker, or BuiltinInvertedReader, its only user
    // that keeps the tracking, for the builtin inverted index tracker.
    const size_t bytes = _ngram_dict_column_reader->mem_usage() + _ngram_bitmap_column_reader->mem_usage();
    if (_owned_mem_tracker) {
        MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->bitmap_index_mem_tracker(), bytes);
    } else {
        MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker(), bytes);
    }
    if (_on_ngram_load) {
        _on_ngram_load(bytes);
    }
    return Status::OK();
}

Status BitmapIndexReader::new_iterator(const IndexReadOptions& opts, BitmapIndexIterator** iterator) {
    SegmentBitmapIndexIterator* segment_iterator = nullptr;
    RETURN_IF_ERROR(new_iterator(opts, &segment_iterator));
    *iterator = segment_iterator;
    return Status::OK();
}

Status BitmapIndexReader::new_iterator(const IndexReadOptions& opts, SegmentBitmapIndexIterator** iterator) {
    std::unique_ptr<IndexedColumnIterator> dict_iter;
    std::unique_ptr<IndexedColumnIterator> bitmap_iter;
    RETURN_IF_ERROR(_dict_column_reader->new_iterator(opts, &dict_iter));
    RETURN_IF_ERROR(_bitmap_column_reader->new_iterator(opts, &bitmap_iter));
    *iterator = new SegmentBitmapIndexIterator(this, opts, std::move(dict_iter), std::move(bitmap_iter), _has_null,
                                               bitmap_nums(), opts.idg_bitmap_file_missing);
    if (opts.prefetch_bitmap_index_pages && opts.read_file != nullptr) {
        (*iterator)->enable_prefetch(opts.read_file, opts.use_page_cache, opts.stats);
    }
    return Status::OK();
}

rowid_t SegmentBitmapIndexIterator::num_dictionaries() const {
    if (_has_null) {
        return _num_bitmap - 1;
    }
    return _num_bitmap;
}

Status SegmentBitmapIndexIterator::seek_dict_by_ngram(const void* value, roaring::Roaring* roaring) const {
    if (_reader->gram_num() <= 0) {
        // _num_bitmap means how many dicts exist. should return all dicts here.
        roaring->addRange(0, num_dictionaries());
        return Status::OK();
    }

    if (_reader->type_info()->type() != TYPE_VARCHAR && _reader->type_info()->type() != TYPE_CHAR) {
        return Status::NotSupported("ngram seek for dictionary only support string/char type in bitmap index");
    }

    const auto gram_num = _reader->gram_num();
    const auto* slice_val = static_cast<const Slice*>(value);

    std::vector<size_t> index;
    const size_t slice_gram_num = get_utf8_index(*slice_val, &index);

    if (slice_gram_num < gram_num) {
        // _num_bitmap means how many dicts exist. should return all dicts here.
        roaring->addRange(0, num_dictionaries());
        return Status::OK();
    }

    RETURN_IF_ERROR(_init_ngram_iterators());
    std::vector<Slice> ngrams;
    ngrams.reserve(slice_gram_num - gram_num + 1);

    for (size_t j = 0; j + gram_num <= slice_gram_num; ++j) {
        // find next ngram
        size_t cur_ngram_length =
                j + gram_num < slice_gram_num ? index[j + gram_num] - index[j] : slice_val->get_size() - index[j];
        Slice cur_ngram(slice_val->data + index[j], cur_ngram_length);
        ngrams.emplace_back(cur_ngram);
    }
    std::ranges::sort(ngrams);
    // A repeated ngram selects nothing more.
    ngrams.erase(std::unique(ngrams.begin(), ngrams.end()), ngrams.end());

    // All the ngrams are looked up before any of their bitmaps is read, so that a cold lookup waits for one round of
    // dictionary page reads and one round of bitmap page reads (if the iterator prefetches), not for two reads per
    // ngram one after another.
    const bool prefetch = ngrams.size() > 1 && prefetch_enabled();
    if (prefetch) {
        std::vector<PagePointer> pages;
        for (const auto& ngram : ngrams) {
            PagePointer page;
            if (pages.size() < _max_prefetch_wildcard_pages &&
                _reader->_ngram_dict_column_reader->data_page_at_or_after(&ngram, &page) &&
                (pages.empty() || pages.back().offset != page.offset)) {
                pages.push_back(page);
            }
        }
        // The ngrams are sorted, so their pages are too. A small ngram dictionary has a single page, which the first
        // seek reads right away: there is nothing to overlap its read with.
        if (pages.size() > 1) {
            for (const auto& page : pages) {
                _prefetch_page(page);
            }
        }
    }
    std::vector<rowid_t> ordinals;
    ordinals.reserve(ngrams.size());
    for (const auto& cur_ngram : ngrams) {
        bool match = false;
        RETURN_IF_ERROR(_ngram_dict_column_iter->seek_at_or_after(&cur_ngram, &match));
        if (!match) {
            // Clear rowids bitmap here, otherwise the caller might mistakenly treat the remaining values in the
            // bitmap as matched rowids.
            roaring->clear();
            return Status::OK();
        }
        ordinals.push_back(_ngram_dict_column_iter->get_current_ordinal());
    }
    if (prefetch) {
        // The ngrams are distinct and sorted, and so are their ordinals.
        SparseRange<> ranges;
        for (rowid_t ordinal : ordinals) {
            ranges.add(Range<>(ordinal, ordinal + 1));
        }
        // Their bitmaps are all read unless an intersection empties: the first pages are asked for.
        _prefetch_pages_of_ordinals(*_reader->_ngram_bitmap_column_reader, ranges, 2, _max_prefetch_wildcard_pages,
                                    false);
    }

    bool first = true;
    for (rowid_t ordinal : ordinals) {
        RETURN_IF_ERROR(_ngram_bitmap_column_iter->seek_to_ordinal(ordinal));
        size_t num_to_read = 1;
        size_t num_read = num_to_read;
        auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
        RETURN_IF_ERROR(_ngram_bitmap_column_iter->next_batch(&num_read, column.get()));
        if (num_to_read != num_read) {
            return Status::InternalError(fmt::format(
                    "read ngram bitmap column failed, expect {} rows, but got {} rows.", num_to_read, num_read));
        }

        ColumnViewer<TYPE_VARCHAR> viewer(std::move(column));
        const auto str_bitmap = viewer.value(0);

        const auto tmp = Roaring::read(str_bitmap.data, false);
        if (first) {
            *roaring |= tmp;
            first = false;
        } else {
            *roaring &= tmp;
        }

        if (roaring->cardinality() == 0) {
            // no words match, fast fail
            return Status::OK();
        }
    }
    return Status::OK();
}

StatusOr<Buffer<rowid_t>> SegmentBitmapIndexIterator::filter_dict_by_predicate(
        const roaring::Roaring* rowids, const std::function<bool(const Slice*)>& predicate) const {
    Buffer<rowid_t> hit_rowids;

    // Check if dictionary column has ordinal index
    // Old indexes or indexes without ngram support don't have ordinal index on dictionary column
    if (!_reader->_dict_column_reader->support_ordinal_seek()) {
        // Fallback to sequential scan for old indexes without ordinal index
        // Use value seek to start from the beginning (empty slice is the minimum value for strings)
        Slice min_value("", 0);
        bool exact_match = false;
        RETURN_IF_ERROR(_dict_column_iter->seek_at_or_after(&min_value, &exact_match));

        const auto num_dicts = num_dictionaries();
        auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);

        // Read all dictionaries starting from current position
        rowid_t start_ordinal = _dict_column_iter->get_current_ordinal();
        size_t to_read = num_dicts - start_ordinal;
        size_t read = to_read;
        RETURN_IF_ERROR(_dict_column_iter->next_batch(&read, col.get()));
        if (to_read != read) {
            return Status::InternalError(
                    fmt::format("read dict column failed, expect {} rows, but got {} rows.", to_read, read));
        }

        ColumnViewer<TYPE_VARCHAR> viewer(std::move(col));
        for (uint32_t i = 0; i < viewer.size(); ++i) {
            rowid_t dict_ordinal = start_ordinal + i;
            if (rowids->contains(dict_ordinal)) {
                auto value = viewer.value(i);
                if (predicate(&value)) {
                    hit_rowids.push_back(dict_ordinal);
                }
            }
        }
    } else {
        // Fast path: use seek_to_ordinal for indexes with ordinal index
        uint32_t from, to;
        const auto max_range = rowids->cardinality();
        if (prefetch_enabled()) {
            // The ranges are read one after another: their dictionary pages are asked for at once first.
            SparseRange<> ranges;
            BitmapRangeIterator range_it(*rowids);
            while (range_it.next_range(max_range, &from, &to)) {
                ranges.add(Range<>(from, to));
            }
            _prefetch_pages_of_ordinals(*_reader->_dict_column_reader, ranges, 2, _max_prefetch_wildcard_pages, true);
        }
        BitmapRangeIterator it(*rowids);
        while (it.next_range(max_range, &from, &to)) {
            auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
            RETURN_IF_ERROR(_dict_column_iter->seek_to_ordinal(from));
            size_t num_to_read = to - from;
            size_t read = num_to_read;
            RETURN_IF_ERROR(_dict_column_iter->next_batch(&read, col.get()));
            if (num_to_read != read) {
                return Status::InternalError(
                        fmt::format("read dict column failed, expect {} rows, but got {} rows.", num_to_read, read));
            }

            ColumnViewer<TYPE_VARCHAR> viewer(std::move(col));
            for (int i = 0; i < viewer.size(); ++i) {
                auto value = viewer.value(i);
                if (predicate(&value)) {
                    hit_rowids.push_back(from + i);
                }
            }
        }
    }
    return std::move(hit_rowids);
}

Status SegmentBitmapIndexIterator::_init_ngram_iterators() const {
    if (_ngram_dict_column_iter != nullptr && _ngram_bitmap_column_iter != nullptr) {
        return Status::OK();
    }
    RETURN_IF_ERROR(_reader->load_ngram(_opts));
    if (_reader->_ngram_dict_column_reader == nullptr || _reader->_ngram_bitmap_column_reader == nullptr) {
        return Status::InternalError("ngram bitmap index reader is not opened.");
    }
    RETURN_IF_ERROR(_reader->_ngram_dict_column_reader->new_iterator(_opts, &_ngram_dict_column_iter));
    return _reader->_ngram_bitmap_column_reader->new_iterator(_opts, &_ngram_bitmap_column_iter);
}

Status SegmentBitmapIndexIterator::next_batch_ngram(rowid_t ordinal, size_t* n, Column* column) const {
    if (_reader->ngram_bitmap_nums() > 0) {
        RETURN_IF_ERROR(_init_ngram_iterators());
        if (!(0 <= ordinal && ordinal < _reader->ngram_bitmap_nums())) {
            return Status::InvalidArgument("ordinal is out of range while reading ngram bitmap");
        }
        RETURN_IF_ERROR(_ngram_dict_column_iter->seek_to_ordinal(ordinal));
        return _ngram_dict_column_iter->next_batch(n, column);
    }
    *n = 0;
    return Status::OK();
}

Status SegmentBitmapIndexIterator::read_ngram_bitmap(rowid_t ordinal, Roaring* result) const {
    if (_reader->ngram_bitmap_nums() > 0) {
        RETURN_IF_ERROR(_init_ngram_iterators());
        if (!(0 <= ordinal && ordinal < _reader->ngram_bitmap_nums())) {
            return Status::InvalidArgument("ordinal is out of range while reading ngram bitmap");
        }
        auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
        RETURN_IF_ERROR(_ngram_bitmap_column_iter->seek_to_ordinal(ordinal));
        size_t num_to_read = 1;
        size_t num_read = num_to_read;
        RETURN_IF_ERROR(_ngram_bitmap_column_iter->next_batch(&num_read, column.get()));
        if (num_to_read != num_read) {
            return Status::InternalError(fmt::format(
                    "read ngram bitmap column failed, expect {} rows, but got {} rows.", num_to_read, num_read));
        }
        const ColumnViewer<TYPE_VARCHAR> viewer(std::move(column));
        const auto value = viewer.value(0);
        *result = Roaring::read(value.data, false);
    }
    return Status::OK();
}

Status SegmentBitmapIndexIterator::seek_dictionary(const void* value, bool* exact_match) {
    RETURN_IF_ERROR(_dict_column_iter->seek_at_or_after(value, exact_match));
    _current_rowid = _dict_column_iter->get_current_ordinal();
    return Status::OK();
}

Status SegmentBitmapIndexIterator::next_batch_dictionary(size_t* n, Column* column) {
    RETURN_IF_ERROR(_dict_column_iter->next_batch(n, column));
    _current_rowid += *n;
    return Status::OK();
}

StatusOr<Buffer<rowid_t>> SegmentBitmapIndexIterator::seek_dictionary_by_predicate(const DictPredicate& predicate,
                                                                                   const Slice& from_value,
                                                                                   size_t search_size) {
    if (_reader->type_info()->type() != TYPE_VARCHAR && _reader->type_info()->type() != TYPE_CHAR) {
        return Status::NotSupported("predicate seek for dictionary only support string/char type bitmap index");
    }
    auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
    bool exact_match;
    RETURN_IF_ERROR(seek_dictionary(&from_value, &exact_match));
    size_t beg_rowid = _current_rowid;
    RETURN_IF_ERROR(next_batch_dictionary(&search_size, column.get()));
    ASSIGN_OR_RETURN(auto ret, predicate(*column));

    const auto* hit_column = down_cast<const BooleanColumn*>(ret.get());
    Buffer<rowid_t> hit_rowids;
    for (int i = 0; i < hit_column->size(); ++i) {
        if (hit_column->get_data()[i]) {
            hit_rowids.push_back(beg_rowid + i);
        }
    }
    return hit_rowids;
}

Status SegmentBitmapIndexIterator::read_bitmap(rowid_t ordinal, Roaring* result) {
    DCHECK(0 <= ordinal && ordinal < _reader->bitmap_nums());

    auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
    RETURN_IF_ERROR(_bitmap_column_iter->seek_to_ordinal(ordinal));
    size_t num_to_read = 1;
    size_t num_read = num_to_read;
    RETURN_IF_ERROR(_bitmap_column_iter->next_batch(&num_read, column.get()));
    DCHECK(num_to_read == num_read);

    ColumnViewer<TYPE_VARCHAR> viewer(std::move(column));
    auto value = viewer.value(0);

    *result = Roaring::read(value.data, false);
    return Status::OK();
}

Status SegmentBitmapIndexIterator::read_union_bitmap(rowid_t from, rowid_t to, Roaring* result) {
    DCHECK(0 <= from && from <= to && to <= _reader->bitmap_nums());

    for (rowid_t pos = from; pos < to; pos++) {
        Roaring bitmap;
        RETURN_IF_ERROR(read_bitmap(pos, &bitmap));
        *result |= bitmap;
    }
    return Status::OK();
}

Status SegmentBitmapIndexIterator::read_union_bitmap(const SparseRange<>& range, Roaring* result) {
    for (size_t i = 0; i < range.size(); i++) { // NOLINT
        const Range<>& r = range[i];
        RETURN_IF_ERROR(read_union_bitmap(r.begin(), r.end(), result));
    }
    return Status::OK();
}

Status SegmentBitmapIndexIterator::read_union_bitmap(const Buffer<rowid_t>& rowids, Roaring* result) {
    for (const auto& rowid : rowids) {
        Roaring bitmap;
        RETURN_IF_ERROR(read_bitmap(rowid, &bitmap));
        *result |= bitmap;
    }
    return Status::OK();
}

void SegmentBitmapIndexIterator::prefetch_dictionary_page(const void* value) {
    if (_prefetch_file == nullptr || _prefetch_disabled) {
        return;
    }
    PagePointer page;
    if (_reader->_dict_column_reader->data_page_at_or_after(value, &page)) {
        _prefetch_page(page);
    }
}

void SegmentBitmapIndexIterator::prefetch_bitmap_pages(const SparseRange<>& ordinals) {
    if (_prefetch_file == nullptr || _prefetch_disabled) {
        return;
    }
    _prefetch_pages_of_ordinals(*_reader->_bitmap_column_reader, ordinals, 1, _max_prefetch_bitmap_pages, false);
}

void SegmentBitmapIndexIterator::_prefetch_pages_of_ordinals(const IndexedColumnReader& column,
                                                             const SparseRange<>& ordinals, size_t min_pages,
                                                             size_t max_pages, bool none_if_more) const {
    if (_prefetch_disabled) {
        return;
    }
    // Distinct pages, in order: ranges in ascending order that share a page list it one after another, and only the
    // first page of a range can be the last page of the range before it. The cap counts distinct pages, so that many
    // ranges on one page do not use it up.
    // With |none_if_more|, one page past the cap is collected to tell that there are more.
    const size_t limit = none_if_more ? max_pages + 1 : max_pages;
    std::vector<PagePointer> pages;
    std::vector<PagePointer> range_pages;
    for (size_t i = 0; i < ordinals.size() && pages.size() < limit; i++) { // NOLINT
        range_pages.clear();
        column.data_pages_of_ordinals(ordinals[i].begin(), ordinals[i].end(), limit - pages.size() + 1, &range_pages);
        for (const auto& page : range_pages) {
            if (pages.size() < limit && (pages.empty() || pages.back().offset != page.offset)) {
                pages.push_back(page);
            }
        }
    }
    if (pages.size() < min_pages || pages.size() > max_pages) {
        return;
    }
    for (const auto& page : pages) {
        _prefetch_page(page);
    }
}

void SegmentBitmapIndexIterator::_prefetch_page(const PagePointer& page) const {
    if (_prefetch_disabled || page.size == 0 || !_prefetched_pages.insert(page.offset).second) {
        return;
    }
    if (_prefetch_use_page_cache) {
        auto* cache = StoragePageCache::instance();
        PageCacheHandle handle;
        if (cache != nullptr && cache->available() &&
            cache->lookup(_prefetch_file->page_cache_key(page.offset), &handle)) {
            return;
        }
    }
    auto handle_or = _prefetch_file->warm_cache_async(page.offset, page.size, true /* urgent */);
    if (!handle_or.ok()) {
        // Nothing here is required for correctness: the reads fetch whatever was not prefetched.
        VLOG(2) << "stop prefetching the bitmap index pages of " << _prefetch_file->filename() << ": "
                << handle_or.status();
        _prefetch_disabled = true;
        return;
    }
    if (_prefetch_stats != nullptr) {
        _prefetch_stats->bitmap_index_prefetch_pages++;
        _prefetch_stats->bitmap_index_prefetch_blocks += static_cast<int64_t>((*handle_or)->submitted_blocks());
    }
    _prefetch_handles.emplace_back(std::move(handle_or).value());
}

} // namespace starrocks
