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
#include <vector>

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
    if (meta.has_ngram_dict_column() && meta.has_ngram_bitmap_column()) {
        const IndexedColumnMetaPB& ngram_dict_meta = meta.ngram_dict_column();
        const IndexedColumnMetaPB& ngram_bitmap_meta = meta.ngram_bitmap_column();
        _ngram_dict_column_reader = std::make_unique<IndexedColumnReader>(ngram_dict_meta);
        _ngram_bitmap_column_reader = std::make_unique<IndexedColumnReader>(ngram_bitmap_meta);
        RETURN_IF_ERROR(_ngram_dict_column_reader->load(opts));
        RETURN_IF_ERROR(_ngram_bitmap_column_reader->load(opts));
    } else {
        _ngram_dict_column_reader = nullptr;
        _ngram_bitmap_column_reader = nullptr;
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
    std::unique_ptr<IndexedColumnIterator> ngram_dict_iter = nullptr;
    std::unique_ptr<IndexedColumnIterator> ngram_bitmap_iter = nullptr;
    RETURN_IF_ERROR(_dict_column_reader->new_iterator(opts, &dict_iter));
    RETURN_IF_ERROR(_bitmap_column_reader->new_iterator(opts, &bitmap_iter));
    if (_ngram_dict_column_reader != nullptr && _ngram_bitmap_column_reader != nullptr) {
        RETURN_IF_ERROR(_ngram_dict_column_reader->new_iterator(opts, &ngram_dict_iter));
        RETURN_IF_ERROR(_ngram_bitmap_column_reader->new_iterator(opts, &ngram_bitmap_iter));
    }
    *iterator = new SegmentBitmapIndexIterator(this, std::move(dict_iter), std::move(bitmap_iter),
                                               std::move(ngram_dict_iter), std::move(ngram_bitmap_iter), _has_null,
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

    if (_ngram_dict_column_iter == nullptr || _ngram_bitmap_column_iter == nullptr) {
        return Status::InternalError("ngram bitmap index reader is not opened.");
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

    bool first = true;
    for (const auto& cur_ngram : ngrams) {
        // search in order.
        bool match = false;
        RETURN_IF_ERROR(_ngram_dict_column_iter->seek_at_or_after(&cur_ngram, &match));
        if (!match) {
            // Clear rowids bitmap here, otherwise the caller might mistakenly treat the remaining values in the
            // bitmap as matched rowids.
            roaring->clear();
            return Status::OK();
        }

        RETURN_IF_ERROR(_ngram_bitmap_column_iter->seek_to_ordinal(_ngram_dict_column_iter->get_current_ordinal()));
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
        BitmapRangeIterator it(*rowids);
        uint32_t from, to;
        const auto max_range = rowids->cardinality();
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

Status SegmentBitmapIndexIterator::next_batch_ngram(rowid_t ordinal, size_t* n, Column* column) const {
    if (_ngram_dict_column_iter != nullptr) {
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
    if (_ngram_bitmap_column_iter != nullptr) {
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

namespace {

// Unions many serialized bitmaps into `result`. They are read in batches of consecutive ordinals, with one seek and
// one next_batch() per batch, and each batch is merged with one Roaring::fastunion() and then one in-place union into
// the result: reading and merging them one at a time costs a seek, a new column and an in-place union per bitmap,
// which dominates when a dictionary has many entries with small bitmaps (mostly distinct values).
class BitmapUnion {
public:
    static constexpr size_t kBatchSize = 4096;

    BitmapUnion(IndexedColumnIterator* iter, Roaring* result)
            : _iter(iter), _result(result), _column(ChunkFactory::column_from_field_type(TYPE_VARCHAR, false)) {}

    // Adds the bitmaps of ordinals [from, to).
    Status add_range(rowid_t from, rowid_t to) {
        auto* values = down_cast<BinaryColumn*>(_column.get());
        while (from < to) {
            const size_t num_to_read = std::min<size_t>(kBatchSize - _bitmaps.size(), to - from);
            size_t num_read = num_to_read;
            _column->reset_column();
            RETURN_IF_ERROR(_iter->seek_to_ordinal(from));
            RETURN_IF_ERROR(_iter->next_batch(&num_read, _column.get()));
            if (num_read != num_to_read) {
                return Status::InternalError(fmt::format("read bitmap column failed, expect {} rows, but got {} rows.",
                                                         num_to_read, num_read));
            }
            for (size_t i = 0; i < num_read; ++i) {
                _bitmaps.emplace_back(Roaring::read(values->get_slice(i).data, false));
            }
            if (_bitmaps.size() == kBatchSize) {
                _merge();
            }
            from += num_read;
        }
        return Status::OK();
    }

    void finish() { _merge(); }

private:
    void _merge() {
        if (_bitmaps.empty()) {
            return;
        }
        _inputs.clear();
        for (const auto& bitmap : _bitmaps) {
            _inputs.push_back(&bitmap);
        }
        *_result |= Roaring::fastunion(_inputs.size(), _inputs.data());
        _bitmaps.clear();
    }

    IndexedColumnIterator* _iter;
    Roaring* _result;
    MutableColumnPtr _column;
    std::vector<Roaring> _bitmaps;
    std::vector<const Roaring*> _inputs;
};

} // namespace

Status SegmentBitmapIndexIterator::read_union_bitmap(rowid_t from, rowid_t to, Roaring* result) {
    DCHECK(0 <= from && from <= to && to <= _reader->bitmap_nums());

    BitmapUnion bitmap_union(_bitmap_column_iter.get(), result);
    RETURN_IF_ERROR(bitmap_union.add_range(from, to));
    bitmap_union.finish();
    return Status::OK();
}

Status SegmentBitmapIndexIterator::read_union_bitmap(const SparseRange<>& range, Roaring* result) {
    BitmapUnion bitmap_union(_bitmap_column_iter.get(), result);
    for (size_t i = 0; i < range.size(); i++) { // NOLINT
        const Range<>& r = range[i];
        DCHECK(r.end() <= _reader->bitmap_nums());
        RETURN_IF_ERROR(bitmap_union.add_range(r.begin(), r.end()));
    }
    bitmap_union.finish();
    return Status::OK();
}

Status SegmentBitmapIndexIterator::read_union_bitmap(const Buffer<rowid_t>& rowids, Roaring* result) {
    BitmapUnion bitmap_union(_bitmap_column_iter.get(), result);
    for (size_t i = 0; i < rowids.size();) {
        // a run of consecutive ordinals is read in one batch
        size_t j = i + 1;
        while (j < rowids.size() && rowids[j] == rowids[j - 1] + 1) {
            ++j;
        }
        DCHECK(rowids[j - 1] < _reader->bitmap_nums());
        RETURN_IF_ERROR(bitmap_union.add_range(rowids[i], rowids[j - 1] + 1));
        i = j;
    }
    bitmap_union.finish();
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
    std::vector<PagePointer> pages;
    for (size_t i = 0; i < ordinals.size() && pages.size() < _max_prefetch_bitmap_pages; i++) { // NOLINT
        _reader->_bitmap_column_reader->data_pages_of_ordinals(ordinals[i].begin(), ordinals[i].end(),
                                                               _max_prefetch_bitmap_pages - pages.size(), &pages);
    }
    for (const auto& page : pages) {
        _prefetch_page(page);
    }
}

void SegmentBitmapIndexIterator::_prefetch_page(const PagePointer& page) {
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
