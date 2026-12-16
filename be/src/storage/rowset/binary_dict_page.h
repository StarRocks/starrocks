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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/binary_dict_page.h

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
#include <string>

#include "base/phmap/phmap.h"
#include "gen_cpp/segment.pb.h"
#include "gutil/hash/string_hash.h"
#include "runtime/mem_pool.h"
#include "storage/olap_common.h"
#include "storage/rowset/binary_plain_page.h"
#include "storage/rowset/options.h"
#include "storage/types.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

// This type of page use dictionary encoding for strings.
// There is only one dictionary page for all the data pages within a column.
//
// Layout for dictionary encoded page:
// Either header + embedded codeword page, which can be encoded with any
//        int PageBuilder, when mode_ = DICT_ENCODING.
// Or     header + embedded BinaryPlainPage, when mode_ = PLAIN_ENCOING.
// Data pages start with mode_ = DICT_ENCODING, when the the size of dictionary
// page go beyond the option_->dict_page_size, the subsequent data pages will switch
// to string plain page automatically.
class BinaryDictPageBuilder final : public PageBuilder {
public:
    explicit BinaryDictPageBuilder(const PageBuilderOptions& options);

    bool is_page_full() override;

    uint32_t add(const uint8_t* vals, uint32_t count) override;

    faststring* finish() override;

    // Asks the builder of the page finish() returned: a bitshuffle page of dictionary codes, or a plain page once the
    // dictionary is full.
    bool shrinking_saves_a_size_class(const faststring& page) const override {
        return _data_page_builder->shrinking_saves_a_size_class(page);
    }

    void reset() override;

    uint32_t count() const override;

    uint64_t size() const override;

    faststring* get_dictionary_page() override;

    void reserve_dictionary(size_t bytes) override;

    Status get_first_value(void* value) const override;

    Status get_last_value(void* value) const override;

    bool is_valid_global_dict(const GlobalDictMap* global_dict) const override;

    // Return true iff all pages so far are encoded by dictionary encoding.
    // this method normally should be called after all data pages finish
    // write, i.e, after `finish` has been called.
    bool all_dict_encoded() const override { return _encoding_type == DICT_ENCODING; }

private:
    struct HashOfSlice {
        // Enable heterogeneous lookup.
        typedef bool is_transparent;

        size_t operator()(const Slice& slice) const { return HashStringThoroughly(slice.data, slice.size); }

        size_t operator()(const std::string& s) const { return HashStringThoroughly(s.data(), s.size()); }
    };

    struct Eq {
        // Enable heterogeneous lookup.
        typedef bool is_transparent;

        bool operator()(const Slice& s1, const Slice& s2) const { return s1 == s2; }
    };

    PageBuilderOptions _options;
    bool _finished{false};

    std::unique_ptr<PageBuilder> _data_page_builder;

    std::unique_ptr<BinaryPlainPageBuilder> _dict_builder;

    EncodingTypePB _encoding_type{DICT_ENCODING};
    // query for dict item -> dict id
    phmap::flat_hash_map<std::string, uint32_t, HashOfSlice, Eq> _dictionary;
    faststring _first_value;
};

template <LogicalType Type>
class BinaryDictPageDecoder final : public PageDecoder {
public:
    BinaryDictPageDecoder(Slice data);

    Status init() override;

    Status seek_to_position_in_page(uint32_t pos) override;

    Status next_batch(size_t* n, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    Status next_batch_with_filter(Column* column, const SparseRange<>& range,
                                  const std::vector<const ColumnPredicate*>& compound_and_predicates,
                                  const uint8_t* null_data, uint8_t* selection, uint16_t* selected_idx) override;

    Status read_by_rowids(const ordinal_t first_ordinal_in_page, const rowid_t* rowids, size_t* count,
                          Column* column) override;

    Status read_dict_codes_by_rowids(const ordinal_t first_ordinal_in_page, const rowid_t* rowids, size_t* count,
                                     Column* dst) override;

    uint32_t count() const override { return _data_page_decoder->count(); }

    uint32_t current_index() const override { return _data_page_decoder->current_index(); }

    EncodingTypePB encoding_type() const override { return _encoding_type; }

    void set_dict_decoder(PageDecoder* dict_decoder);

    Status next_dict_codes(size_t* n, Column* dst) override;

    Status next_dict_codes(const SparseRange<>& range, Column* dst) override;

    void reserve_col(size_t n, Column* column) override;
    bool supports_read_by_rowids() const override { return true; }

private:
    Slice _data;
    std::unique_ptr<PageDecoder> _data_page_decoder;
    const BinaryPlainPageDecoder<Type>* _dict_decoder = nullptr;
    bool _parsed{false};
    EncodingTypePB _encoding_type{UNKNOWN_ENCODING};
    MutableColumnPtr _vec_code_buf;

    uint32_t _max_value_length = 0;
};

} // namespace starrocks
