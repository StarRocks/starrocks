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

#include <bit>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "base/phmap/phmap.h"
#include "gen_cpp/segment.pb.h"
#include "gutil/hash/string_hash.h"
#include "runtime/mem_pool.h"
#include "storage/olap_common.h"
#include "storage/rowset/bitshuffle_page.h"
#include "storage/rowset/options.h"
#include "storage/rowset/plain_page.h"
#include "storage/types.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

// This type of page use dictionary encoding for numbers.
// There is only one dictionary page for all the data pages within a column.
//
// Layout for dictionary encoded page:
// Either header + embedded codeword page, which can be encoded with any
//        int PageBuilder, when mode_ = DICT_ENCODING.
// Or     header + embedded BitshufflePageBuilder, when mode_ = PLAIN_ENCOING.
// Data pages start with mode_ = DICT_ENCODING, when the the size of dictionary
// page go beyond the option_->dict_page_size, the subsequent data pages will switch
// to string plain page automatically.

// DictPageBuilder has two encoders, data-page-builder and dict-builder
// dict-builder is used to encode the dictionary, data-page-builder is used to encode the
// dictionary's index. data-page-builder and dict-builder use BitshufflePageBuilder for encoding
// Because when the dictionary page is full, data-page-builder will no longer store the index of the
// dictionary page, but instead store the data itself, data-page-builder needs to reserve a segment
// of space in advance to store the encoding type, indicating whether this page stores the index of
// the dictionary page or the data

// The maximum value of int32 is 2147483647, representing that a dictionary page can store
// a maximum of 2147483648 elements. If a dictionary page stores 2147483648 elements, assuming
// one element only occupies one byte, the size of the dictionary page will be 2GB, which is
// impossible. Therefore, int32 is sufficient to store the index of the dictionary page,
// and overflow will not occur.
template <LogicalType field_type>
struct DataTypeTraits {
    static const LogicalType type = TYPE_INT;
};

template <>
struct DataTypeTraits<TYPE_SMALLINT> {
    static const LogicalType type = TYPE_UNSIGNED_SMALLINT;
};

// The hash and equality that decide whether two values share a dictionary entry. DictPageBuilder looks its
// dictionary up with them, and DictColumnWriter::speculate_encoding() counts distinct values with them.
// A row reads back the bytes of its entry, so two values may share an entry only when their bytes are equal.
// FLOAT and DOUBLE therefore compare their bit patterns. The default phmap::Hash and phmap::EqualTo follow
// IEEE-754 equality instead: +0.0 == -0.0, so the rows of whichever zero came second would read back as the
// other one, and NaN != NaN, so every NaN row would take a dictionary entry of its own. For the other types,
// equal values have equal bytes, so they keep the defaults.
template <typename T>
struct DictKeyTraits {
    using Hash = phmap::priv::hash_default_hash<T>;
    using Eq = phmap::priv::hash_default_eq<T>;
};

template <typename T, typename Bits>
struct BitwiseDictKeyTraits {
    static_assert(sizeof(T) == sizeof(Bits));
    struct Hash {
        size_t operator()(T value) const { return phmap::Hash<Bits>()(std::bit_cast<Bits>(value)); }
    };
    struct Eq {
        bool operator()(T lhs, T rhs) const { return std::bit_cast<Bits>(lhs) == std::bit_cast<Bits>(rhs); }
    };
};

template <>
struct DictKeyTraits<float> : public BitwiseDictKeyTraits<float, uint32_t> {};

template <>
struct DictKeyTraits<double> : public BitwiseDictKeyTraits<double, uint64_t> {};

template <LogicalType Type>
class DictPageBuilder final : public PageBuilder {
    using ValueType = StorageCppType<Type>;
    using ValueCodeType = StorageCppType<DataTypeTraits<Type>::type>;

public:
    explicit DictPageBuilder(const PageBuilderOptions& options);

    bool is_page_full() override;

    uint32_t add(const uint8_t* vals, uint32_t count) override;

    faststring* finish() override;

    void reset() override;

    uint32_t count() const override;

    uint64_t size() const override;

    faststring* get_dictionary_page() override;

    Status get_first_value(void* value) const override;

    Status get_last_value(void* value) const override;

    bool is_valid_global_dict(const GlobalDictMap* global_dict) const override;

    // Return true iff all pages so far are encoded by dictionary encoding.
    // this method normally should be called after all data pages finish
    // write, i.e, after `finish` has been called.
    bool all_dict_encoded() const override { return _encoding_type == DICT_ENCODING; }

private:
    enum { SIZE_OF_TYPE = StorageCppTypeSize<Type> };

    PageBuilderOptions _options;
    bool _finished{false};

    std::unique_ptr<PageBuilder> _data_page_builder;

    std::unique_ptr<BitshufflePageBuilder<Type>> _dict_builder;

    EncodingTypePB _encoding_type{DICT_ENCODING};
    // query for dict item -> dict id
    phmap::flat_hash_map<ValueType, ValueCodeType, typename DictKeyTraits<ValueType>::Hash,
                         typename DictKeyTraits<ValueType>::Eq>
            _dictionary;
    ValueType _first_value;
};

// DictPageDecoder initially holds a segment of memory, and from the header of this memory segment,
// you can determine the encoding method used, whether it's DICT_ENCODING or BIT_SHUFFLE.
// When initializing DictPageDecoder, it does not load the dictionary page. The dictionary page provides
// an additional function set_dict_decoder, which sets the dict-decoder to BitshufflePageBuilder.
// When reading data, if the encoding method is BIT_SHUFFLE, you can directly load the data from the
// data-page-decoder. If it's not BIT_SHUFFLE, it means that the data-page does not store the actual data
// but rather the index of the data. In this case, you need to load the data from the dictionary.
template <LogicalType Type>
class DictPageDecoder final : public PageDecoder {
    using ValueType = StorageCppType<Type>;
    static_assert(!lt_is_string_or_binary<Type>, "DictPageDecoder does not support string or binary types");

public:
    DictPageDecoder(Slice data);

    Status init() override;

    Status seek_to_position_in_page(uint32_t pos) override;

    Status next_batch(size_t* n, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    uint32_t count() const override { return _data_page_decoder->count(); }

    uint32_t current_index() const override { return _data_page_decoder->current_index(); }

    EncodingTypePB encoding_type() const override { return _encoding_type; }

    void set_dict_decoder(PageDecoder* dict_decoder);

    Status next_dict_codes(size_t* n, Column* dst) override;

    Status next_dict_codes(const SparseRange<>& range, Column* dst) override;

private:
    enum { SIZE_OF_TYPE = StorageCppTypeSize<Type> };
    Slice _data;
    std::unique_ptr<PageDecoder> _data_page_decoder;
    const BitShufflePageDecoder<Type>* _dict_decoder = nullptr;
    bool _parsed{false};
    EncodingTypePB _encoding_type{UNKNOWN_ENCODING};
    MutableColumnPtr _vec_code_buf;
};

} // namespace starrocks
