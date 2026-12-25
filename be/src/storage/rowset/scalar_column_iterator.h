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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/column_reader.h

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

<<<<<<< HEAD
#include "cache/mem_cache/page_handle.h"
=======
#include <limits>
#include <vector>

>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
#include "column/fixed_length_column.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/ordinal_page_index.h"
#include "storage/rowset/parsed_page.h"
#include "storage_primitive/range.h"

namespace starrocks {

class Datum;

// TODO: rename to ScalarColumnIterator
class ScalarColumnIterator final : public ColumnIterator {
public:
    explicit ScalarColumnIterator(ColumnReader* reader);
    ~ScalarColumnIterator() override;

    Status init(const ColumnIteratorOptions& opts) override;

    Status seek_to_first() override;

    Status seek_to_ordinal(ordinal_t ord) override;

    Status seek_to_ordinal_and_calc_element_ordinal(ordinal_t ord) override;

    Status next_batch(size_t* n, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    Status next_batch_with_filter(const SparseRange<>& range, Column* dst,
                                  const std::vector<const ColumnPredicate*>& compound_and_predicates,
                                  Buffer<uint8_t>* selection, Buffer<uint16_t>* selected_idx,
                                  size_t* processed_rows) override;

    ordinal_t get_current_ordinal() const override { return _current_ordinal; }

    ordinal_t num_rows() const override { return _reader->num_rows(); }

    bool has_zone_map() const override { return _reader->has_zone_map(); }

    Status get_row_ranges_by_zone_map(const std::vector<const ColumnPredicate*>& predicate,
                                      const ColumnPredicate* del_predicate, SparseRange<>* range,
                                      CompoundNodeType pred_relation, const Range<>* src_range = nullptr) override;

    bool has_original_bloom_filter_index() const override;
    bool has_ngram_bloom_filter_index() const override;
    Status get_row_ranges_by_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                          SparseRange<>* range) override;

    bool all_page_dict_encoded() const override { return _all_dict_encoded; }

    Status fetch_all_dict_words(std::vector<Slice>* words) const override;

    int dict_lookup(const Slice& word) override;

    void dict_lookup_batch(const std::vector<Datum>& words, std::vector<int>* codes) override;

    Status next_dict_codes(size_t* n, Column* dst) override;

    Status next_dict_codes(const SparseRange<>& range, Column* dst) override;

    Status decode_dict_codes(const int32_t* codes, size_t size, Column* words) override;

    Status fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values) override;

    Status fetch_dict_codes_by_rowid(const rowid_t* rowids, size_t size, Column* values) override;

    ParsedPage* get_current_page() { return _page.get(); }

    ColumnReader* get_column_reader() override { return _reader; }

    Status null_count(size_t* count) override;

    bool is_nullable();

    int64_t element_ordinal() const override { return _element_ordinal; }

    // only work when all_page_dict_encoded was true.
    // used to acquire load local dict
    int dict_size() override;

    StatusOr<std::vector<std::pair<int64_t, int64_t>>> get_io_range_vec(const SparseRange<>& range,
                                                                        Column* dst) override;

    std::string name() const override { return "ScalarColumnIterator"; }

    void reserve_col(size_t n, Column* column) override {
        if (_page != nullptr) {
            _page->reserve_col(n, column);
        } else {
            column->reserve(n);
        }
    }

    bool support_push_down_predicate(const std::vector<const ColumnPredicate*>& compound_and_predicates) override;

private:
    // Only called by DCHECKs.
    bool _geo_destination_matches(const Column* dst) const;
    static Status _seek_to_pos_in_page(ParsedPage* page, ordinal_t offset_in_page);
    Status _load_next_page(bool* eos);
    Status _read_data_page(const OrdinalPageIndexIterator& iter);

    template <LogicalType Type>
    int _do_dict_lookup(const Slice& word);

    template <LogicalType Type>
    void _do_dict_lookup_batch(const std::vector<Datum>& words, std::vector<int>* codes);

    template <LogicalType Type>
    Status _do_next_dict_codes(size_t* n, Column* dst);

    template <LogicalType Type>
    Status _do_next_batch_dict_codes(const SparseRange<>& range, Column* dst);

    template <LogicalType Type>
    Status _do_decode_dict_codes(const int32_t* codes, size_t size, Column* words);

    template <LogicalType Type>
    Status _do_init_dict_decoder();

    template <LogicalType Type>
    Status _fetch_all_dict_words(std::vector<Slice>* words) const;

    template <typename RowidReaderFunc, typename RangeReaderFunc>
    Status _fetch_by_rowid_helper(const rowid_t* rowids, size_t size, Column* values, RowidReaderFunc&& rowid_reader,
                                  RangeReaderFunc&& range_reader);

    template <LogicalType Type>
    Status _load_dict_page();

    bool _contains_deleted_row(uint32_t page_index) const;

    template <typename ReadFunc>
    Status _next_batch_template(const SparseRange<>& range, Column* dst, ReadFunc&& read_func);

    ColumnReader* _reader;

    // 1. The _page represents current page.
    // 2. We define an operation is one seek and following read,
    //    If new seek is issued, the _page will be reset.
    // 3. When _page is null, it means that this reader can not be read.
    std::unique_ptr<ParsedPage> _page;

    // keep dict page decoder
    std::unique_ptr<PageDecoder> _dict_decoder;

    // page iterator used to get next page when current page is finished.
    // This value will be reset when a new seek is issued
    OrdinalPageIndexIterator _page_iter;

    // current value ordinal
    ordinal_t _current_ordinal = 0;

    // page indexes those are DEL_PARTIAL_SATISFIED
    std::optional<std::unordered_set<uint32_t>> _delete_partial_satisfied_pages;

    int (ScalarColumnIterator::*_dict_lookup_func)(const Slice&) = nullptr;
    Status (ScalarColumnIterator::*_next_dict_codes_func)(size_t* n, Column* dst) = nullptr;
    Status (ScalarColumnIterator::*_next_batch_dict_codes_func)(const SparseRange<>& range, Column* dst) = nullptr;
    Status (ScalarColumnIterator::*_decode_dict_codes_func)(const int32_t* codes, size_t size, Column* words) = nullptr;
    Status (ScalarColumnIterator::*_init_dict_decoder_func)() = nullptr;

    Status (ScalarColumnIterator::*_fetch_all_dict_words_func)(std::vector<Slice>* words) const = nullptr;

    // whether all data pages are dict-encoded.
    bool _all_dict_encoded = false;

    // variable used for array column(offset, element)
    // It's used to get element ordinal for specfied offset value.
    int64_t _element_ordinal = 0;

    UInt32Column _array_size;

<<<<<<< HEAD
    // Cached IDG probe result from init(). `_reader` alone only sees the
    // segment-footer-embedded bloom filter, so for fast-path-built bloom
    // filters (sidecar .idx file, no footer payload) we need supplemental
    // bits to surface via has_{original,ngram}_bloom_filter_index() to
    // BloomFilterSupportChecker and to the short-circuit in
    // get_row_ranges_by_bloom_filter. At most one flavor can be present per
    // column at a time, matching the footer constraint.
    bool _has_idg_ngram_bf = false;
    bool _has_idg_original_bf = false;
=======
    // For an array/map size column: entry i is the number of elements before row i of page `_offsets_page`, known up
    // to the furthest row of the page sought into so far.
    static constexpr uint32_t kNoPage = std::numeric_limits<uint32_t>::max();
    uint32_t _offsets_page = kNoPage;
    std::vector<uint64_t> _page_element_offsets;
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
};

} // namespace starrocks
