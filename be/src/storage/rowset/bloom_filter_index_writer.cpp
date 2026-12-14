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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bloom_filter_index_writer.cpp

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

#include "storage/rowset/bloom_filter_index_writer.h"

#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "base/hash/murmur_hash3.h"
#include "base/hash/unaligned_access.h"
#include "base/phmap/phmap.h"
#include "base/string/slice.h"
#include "base/string/utf8.h"
#include "common/bloom_filter.h" // for BloomFilterOptions, BloomFilter
#include "common/logging.h"
#include "fs/fs.h"
#include "runtime/type_info_allocator_adapter.h"
#include "storage/rowset/encoding_info.h"
#include "storage/rowset/indexed_column_writer.h"
#include "storage/types.h"
#include "storage_primitive/rowid_types.h"
#include "types/logical_type.h"
#include "types/olap_type_infra.h"
#include "types/storage_type_traits.h"

namespace starrocks {

namespace {

template <typename CppType>
struct BloomFilterTraits {
    using ValueDict = std::set<CppType>;
};

template <>
struct BloomFilterTraits<Slice> {
    using ValueDict = std::set<Slice, Slice::Comparator>;
};

// supported slice types are: TYPE_CHAR|TYPE_VARCHAR
template <LogicalType type>
constexpr bool is_slice_type() {
    return type == TYPE_VARCHAR || type == TYPE_CHAR;
}

template <LogicalType type>
constexpr bool is_int128() {
    return type == TYPE_LARGEINT || type == TYPE_DECIMALV2;
}

template <LogicalType type>
inline StorageCppType<type> get_value(const StorageCppType<type>* v, const TypeInfoPtr& type_info,
                                      const TypeInfoAllocator* allocator) {
    using CppType = StorageCppType<type>;
    if constexpr (is_slice_type<type>()) {
        CppType new_value;
        type_info->deep_copy(&new_value, v, allocator);
        return new_value;
    } else {
        return unaligned_load<CppType>(v);
    }
}

template <LogicalType type>
inline void update_bf(BloomFilter* bf, const StorageCppType<type>& v) {
    using CppType = StorageCppType<type>;
    if constexpr (is_slice_type<type>()) {
        const auto* s = reinterpret_cast<const Slice*>(&v);
        bf->add_bytes(s->data, s->size);
    } else {
        bf->add_bytes(reinterpret_cast<const char*>(&v), sizeof(CppType));
    }
}

// Builder for bloom filter. In starrocks, bloom filter index is used in
// high cardinality key columns and none-agg value columns for high selectivity and storage
// efficiency.
// This builder builds a bloom filter page by every data page, with a page id index.
// Meanwhile, it adds an ordinal index to load bloom filter index according to requirement.
//
template <LogicalType field_type>
class OriginalBloomFilterIndexWriterImpl : public BloomFilterIndexWriter {
public:
    using CppType = StorageCppType<field_type>;
    using ValueDict = typename BloomFilterTraits<CppType>::ValueDict;

    explicit OriginalBloomFilterIndexWriterImpl(const BloomFilterOptions& bf_options, TypeInfoPtr typeinfo)
            : _bf_options(bf_options),
              _typeinfo(std::move(typeinfo)),
              _type_info_allocator(make_type_info_allocator(&_pool)) {}

    ~OriginalBloomFilterIndexWriterImpl() override = default;

    void add_values(const void* values, size_t count) override {
        const auto* v = (const CppType*)values;
        for (int i = 0; i < count; ++i) {
            if (_values.find(unaligned_load<CppType>(v)) == _values.end()) {
                _values.insert(get_value<field_type>(v, _typeinfo, &_type_info_allocator));
            }
            ++v;
        }
    }

    void add_nulls(uint32_t count) override { _has_null |= (count > 0); }

    Status flush() override {
        std::unique_ptr<BloomFilter> bf;
        RETURN_IF_ERROR(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf));
        RETURN_IF_ERROR(bf->init(num_pending(), _bf_options.fpp, _bf_options.strategy));
        bf->set_has_null(_has_null);
        add_pending_to(bf.get());
        _bf_buffer_size += bf->size();
        _bfs.push_back(std::move(bf));
        clear_pending();
        return Status::OK();
    }
    Status finish(WritableFile* wfile, ColumnIndexMetaPB* index_meta) override {
        if (num_pending() > 0) {
            RETURN_IF_ERROR(flush());
        }
        index_meta->set_type(BLOOM_FILTER_INDEX);
        BloomFilterIndexPB* meta = index_meta->mutable_bloom_filter_index();
        meta->set_hash_strategy(_bf_options.strategy);
        meta->set_algorithm(BLOCK_BLOOM_FILTER);

        // write bloom filters
        TypeInfoPtr bf_typeinfo = get_type_info(TYPE_VARCHAR);
        IndexedColumnWriterOptions options;
        options.write_ordinal_index = true;
        options.write_value_index = false;
        options.encoding = PLAIN_ENCODING;
        IndexedColumnWriter bf_writer(options, bf_typeinfo, wfile);
        RETURN_IF_ERROR(bf_writer.init());
        for (auto& bf : _bfs) {
            Slice data(bf->data(), bf->size());
            RETURN_IF_ERROR(bf_writer.add(&data));
        }
        RETURN_IF_ERROR(bf_writer.finish(meta->mutable_bloom_filter()));
        return Status::OK();
    }

    uint64_t size() override {
        uint64_t total_size = _bf_buffer_size;
        total_size += _pool.total_allocated_bytes();
        return total_size;
    }

protected:
    // Distinct values collected for the current page: count, populate page bloom filter, and reset.
    virtual size_t num_pending() const { return _values.size(); }
    virtual void add_pending_to(BloomFilter* bf) {
        for (auto& v : _values) {
            update_bf<field_type>(bf, v);
        }
    }
    virtual void clear_pending() { _values.clear(); }

    BloomFilterOptions _bf_options;
    // distinct values
    ValueDict _values;
    TypeInfoPtr _typeinfo;
    MemPool _pool;
    TypeInfoAllocator _type_info_allocator;

private:
    bool _has_null{false};
    uint64_t _bf_buffer_size{0};
    std::vector<std::unique_ptr<BloomFilter>> _bfs;
};

template <LogicalType field_type, typename Enable = void>
class NgramBloomFilterIndexWriterImpl : public OriginalBloomFilterIndexWriterImpl<field_type> {
public:
    using CppType = StorageCppType<field_type>;
    using OriginalBloomFilterIndexWriterImpl<field_type>::_values;

    explicit NgramBloomFilterIndexWriterImpl(const BloomFilterOptions& bf_options, TypeInfoPtr typeinfo)
            : OriginalBloomFilterIndexWriterImpl<field_type>(bf_options, std::move(typeinfo)) {}

    void add_values(const void* values, size_t count) override { return; }
};

template <LogicalType field_type>
class NgramBloomFilterIndexWriterImpl<field_type, std::enable_if_t<is_slice_type<field_type>()>>
        : public OriginalBloomFilterIndexWriterImpl<field_type> {
public:
    explicit NgramBloomFilterIndexWriterImpl(const BloomFilterOptions& bf_options, TypeInfoPtr typeinfo)
            : OriginalBloomFilterIndexWriterImpl<field_type>(bf_options, std::move(typeinfo)) {}

    void add_values(const void* values, size_t count) override {
        const size_t gram_num = this->_bf_options.gram_num;
        const bool case_sensitive = this->_bf_options.case_sensitive;
        const auto* cur_slice = reinterpret_cast<const Slice*>(values);
        for (size_t i = 0; i < count; ++i, ++cur_slice) {
            Slice value = *cur_slice;
            if (validate_ascii_fast(value.get_data(), value.get_size())) {
                if (value.get_size() < gram_num) {
                    continue;
                }
                if (!case_sensitive) {
                    value = value.tolower(_lower_buf);
                }
                // Every ASCII byte is one UTF-8 character, and ASCII tolower preserves 1-byte width.
                for (size_t j = 0; j + gram_num <= value.get_size(); ++j) {
                    add_gram(value.get_data() + j, gram_num);
                }
                continue;
            }

            // For a case-insensitive index, lowercase the whole value once and build ngrams from the
            // folded copy. The reader lowercases the whole needle before splitting it, so the writer
            // must split in the same order: folding each ngram after slicing would disagree with the
            // reader for context-dependent or length-changing case mappings (e.g. Turkish 'İ').
            if (!case_sensitive) {
                utf8_tolower(value.get_data(), value.get_size(), _lower_buf);
                value = Slice(_lower_buf.data(), _lower_buf.size());
            }

            _index.clear();
            const size_t slice_gram_num = get_utf8_index(value, &_index);
            for (size_t j = 0; j + gram_num <= slice_gram_num; ++j) {
                const size_t cur_ngram_length =
                        j + gram_num < slice_gram_num ? _index[j + gram_num] - _index[j] : value.get_size() - _index[j];
                add_gram(value.get_data() + _index[j], cur_ngram_length);
            }
        }
    }

    uint64_t size() override {
        const size_t lower_heap_bytes = _lower_buf.capacity() > std::string().capacity() ? _lower_buf.capacity() : 0;
        return OriginalBloomFilterIndexWriterImpl<field_type>::size() +
               _hashes.capacity() * (sizeof(uint64_t) + sizeof(uint8_t)) + _index.capacity() * sizeof(size_t) +
               lower_heap_bytes;
    }

protected:
    size_t num_pending() const override { return _hashes.size(); }

    void add_pending_to(BloomFilter* bf) override {
        for (uint64_t h : _hashes) {
            bf->add_hash(h);
        }
    }

    void clear_pending() override {
        // Keep room for a page similar to the one just flushed so the next page does not rehash
        // while growing. phmap::clear() returns early on an already-empty set without freeing its
        // backing array, so swap out any retained table whenever an empty page is flushed.
        const size_t last = _hashes.size();
        if (_hashes.empty()) {
            if (_hashes.capacity() > 0) {
                phmap::flat_hash_set<uint64_t>().swap(_hashes);
            }
        } else {
            _hashes.clear();
            _hashes.reserve(last);
        }
        if (_index.capacity() > kMaxRetainedIndexEntries) {
            std::vector<size_t>().swap(_index);
        }
        if (_lower_buf.capacity() > kMaxRetainedScratchBytes) {
            std::string().swap(_lower_buf);
        }
    }

private:
    // Cap per-writer scratch buffers across pages after an unusually large non-ASCII / folded row.
    static constexpr size_t kMaxRetainedScratchBytes = 512 * 1024;
    static constexpr size_t kMaxRetainedIndexEntries = kMaxRetainedScratchBytes / sizeof(size_t);

    // Dedup by the 64-bit hash that BloomFilter::add_bytes() computes: add_bytes(s) is
    // add_hash(hash(s)), and bloom filter bit insertion is order-independent, so every page without
    // a within-page 64-bit hash collision produces a bit-identical bloom filter without copying
    // distinct ngram strings into MemPool. Even on a 64-bit collision, colliding ngrams share the
    // same hash and bit positions, so false negatives cannot occur.
    void add_gram(const char* data, size_t size) {
        DCHECK_EQ(this->_bf_options.strategy, HASH_MURMUR3_X64_64);
        uint64_t h = 0;
        murmur_hash3_x64_64(data, static_cast<uint32_t>(size), BloomFilter::DEFAULT_SEED, &h);
        _hashes.insert(h);
    }

    phmap::flat_hash_set<uint64_t> _hashes;
    std::vector<size_t> _index;
    std::string _lower_buf;
};
} // namespace

struct BloomFilterBuilderFunctor {
    template <LogicalType ftype>
    Status operator()(std::unique_ptr<BloomFilterIndexWriter>* res, const BloomFilterOptions& bf_options,
                      const TypeInfoPtr& typeinfo) {
        if (bf_options.use_ngram) {
            *res = std::make_unique<NgramBloomFilterIndexWriterImpl<ftype>>(bf_options, typeinfo);
        } else {
            *res = std::make_unique<OriginalBloomFilterIndexWriterImpl<ftype>>(bf_options, typeinfo);
        }
        return Status::OK();
    }
};

// TODO currently we don't support bloom filter index for tinyint/hll/float/double
Status BloomFilterIndexWriter::create(const BloomFilterOptions& bf_options, const TypeInfoPtr& typeinfo,
                                      std::unique_ptr<BloomFilterIndexWriter>* res) {
    if (bf_options.use_ngram && bf_options.gram_num == 0) {
        return Status::InvalidArgument("NGRAMBF index requires gram_num greater than zero");
    }
    return field_type_dispatch_bloomfilter(typeinfo->type(), BloomFilterBuilderFunctor(), res, bf_options, typeinfo);
}

} // namespace starrocks
