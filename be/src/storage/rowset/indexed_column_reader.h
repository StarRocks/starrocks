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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/indexed_column_reader.h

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

#include <memory>
#include <utility>
#include <vector>

#include "base/compression/block_compression.h"
#include "base/string/slice.h"
#include "cache/mem_cache/page_handle.h"
#include "common/status.h"
#include "fs/fs.h"
#include "gen_cpp/segment.pb.h"
#include "storage/rowset/index_page.h"
#include "storage/rowset/options.h"
#include "storage/rowset/page_pointer.h"
#include "storage/rowset/parsed_page.h"
#include "storage/types.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

class KeyCoder;
class TypeInfo;

class EncodingInfo;
class IndexedColumnReader;

class IndexedColumnIterator {
    friend class IndexedColumnReader;

public:
    // Seek to the given ordinal entry. Entry 0 is the first entry.
    // Return NotFound if provided seek point is past the end.
    // Return NotSupported for column without ordinal index.
    Status seek_to_ordinal(ordinal_t idx);

    // Seek the index to the given key, or to the index entry immediately
    // before it. Then seek the data block to the value matching value or to
    // the value immediately after it.
    //
    // Sets *exact_match to indicate whether the seek found the exact
    // key requested.
    //
    // Return NotFound if the given key is greater than all keys in this column.
    // Return NotSupported for column without value index.
    Status seek_at_or_after(const void* key, bool* exact_match);

    // Get the ordinal index that the iterator is currently pointed to.
    ordinal_t get_current_ordinal() const {
        DCHECK(_seeked);
        return _current_ordinal;
    }

    // Reads up to *n values from the current position into `column` and moves past them, so a following call
    // continues with the next values. Needs a seek first.
    Status next_batch(size_t* n, Column* column);

private:
    IndexedColumnIterator(const IndexedColumnReader* reader, IndexReadOptions opts);

    Status _read_data_page(const PagePointer& pp);

    const IndexedColumnReader* _reader = nullptr;
    IndexReadOptions _opts;

    // iterator for ordinal index page
    IndexPageIterator _ordinal_iter;
    // iterator for value index page
    IndexPageIterator _value_iter;

    bool _seeked = false;
    // current in-use index iterator, could be `&_ordinal_iter` or `&_value_iter` or null
    IndexPageIterator* _current_iter = nullptr;
    // seeked data page, containing value at `_current_ordinal`
    std::unique_ptr<ParsedPage> _data_page;
    // next_batch() will read from this position
    ordinal_t _current_ordinal = 0;
};

// thread-safe reader for IndexedColumn (see comments of `IndexedColumnWriter` to understand what IndexedColumn is)
class IndexedColumnReader {
    friend class IndexedColumnIterator;

public:
    IndexedColumnReader(IndexedColumnMetaPB meta) : _meta(std::move(meta)) {}

    Status load(const IndexReadOptions& opts);

    Status new_iterator(const IndexReadOptions& opts, std::unique_ptr<IndexedColumnIterator>* iter);

    int64_t num_values() const { return _num_values; }

    // The data page IndexedColumnIterator::seek_at_or_after(|key|) reads first, looked up in the index load() read,
    // without any I/O. When |key| is greater than every value of that page, the iterator also reads the next page,
    // which is not returned here. Returns false if the column has no value index or no values.
    bool data_page_at_or_after(const void* key, PagePointer* page) const;

    // Appends to |pages| the data pages holding the entries [|from|, |to|), at most |max_pages| of them, looked up in
    // the index load() read, without any I/O. Returns false if the column has no ordinal index.
    bool data_pages_of_ordinals(ordinal_t from, ordinal_t to, size_t max_pages, std::vector<PagePointer>* pages) const;

    const EncodingInfo* encoding_info() const { return _encoding_info; }
    const TypeInfoPtr& type_info() const { return _type_info; }
    bool support_ordinal_seek() const { return _meta.has_ordinal_index_meta(); }
    bool support_value_seek() const { return _meta.has_value_index_meta(); }

    size_t mem_usage() const {
        size_t size = sizeof(IndexedColumnReader) - sizeof(IndexedColumnMetaPB);
        size += _meta.SpaceUsedLong() + _ordinal_index_reader.mem_usage() + _value_index_reader.mem_usage();
        return size;
    }

private:
    Status load_index_page(const IndexReadOptions& opts, const PagePointerPB& pp, PageHandle* handle,
                           IndexPageReader* reader);

    // read a page specified by `pp' from `file' into `handle'
    Status read_page(const IndexReadOptions& opts, const PagePointer& pp, PageHandle* handle, Slice* body,
                     PageFooterPB* footer) const;

    IndexedColumnMetaPB _meta;

    int64_t _num_values = 0;
    // whether this column contains any index page.
    // could be false when the column contains only one data page.
    bool _has_index_page = false;
    // valid only when the column contains only one data page
    PagePointer _sole_data_page;
    IndexPageReader _ordinal_index_reader;
    IndexPageReader _value_index_reader;
    PageHandle _ordinal_index_page_handle;
    PageHandle _value_index_page_handle;

    TypeInfoPtr _type_info = nullptr;
    const EncodingInfo* _encoding_info = nullptr;
    const BlockCompressionCodec* _compress_codec = nullptr;
    const KeyCoder* _validx_key_coder = nullptr;
};

} // namespace starrocks
