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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/column_writer.cpp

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

#include "storage/rowset/column_writer.h"

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory>
#include <type_traits>

#include "base/simd/simd.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "column/raw_data_visitor.h"
#include "common/config_compression_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "fs/fs.h"
#include "gutil/strings/substitute.h"
#include "object_column_writer.h"
#include "storage/index/inverted/inverted_index_option.h"

#ifndef __APPLE__
#include "storage/index/inverted/inverted_plugin_factory.h"
#endif
#include "base/bit/rle_encoding.h"
#include "base/compression/block_compression.h"
#include "base/compression/zstd_dict.h"
#include "base/string/faststring.h"
#include "base/utility/alignment.h"
#include "common/bloom_filter.h"
#include "storage/rowset/array_column_writer.h"
#include "storage/rowset/bitmap_index_writer.h"
#include "storage/rowset/bitshuffle_page.h"
#include "storage/rowset/bloom_filter_index_writer.h"
#include "storage/rowset/dict_page.h"
#include "storage/rowset/encoding_info.h"
#include "storage/rowset/json_column_writer.h"
#include "storage/rowset/map_column_writer.h"
#include "storage/rowset/options.h"
#include "storage/rowset/ordinal_page_index.h"
#include "storage/rowset/page_builder.h"
#include "storage/rowset/page_io.h"
#include "storage/rowset/struct_column_writer.h"
#include "storage/rowset/zone_map_index.h"
#include "storage/storage_metrics.h"
#include "types/geo_type_info.h"
#include "types/logical_type.h"

namespace starrocks {

<<<<<<< HEAD
=======
namespace {

// The v2 write path checks the value slots of NULL rows, and zeroes them where needed, this many bytes at a time, in a
// block on the stack.
constexpr size_t kNullSlotBlockBytes = 4096;

bool has_large_value(const Column& column) {
    if (column.byte_size() <= TypeDescriptor::LARGE_VARCHAR_LENGTH_THRESHOLD) {
        return false;
    }

    const Column* data_column = ColumnHelper::get_data_column(&column);
    return data_column->max_one_element_serialize_size() >
           TypeDescriptor::LARGE_VARCHAR_LENGTH_THRESHOLD + sizeof(uint32_t);
}

} // namespace

>>>>>>> e574c5c7b8a... [BugFix][RB-1320] Zero the value slots of NULL rows in v2 data pages (#68816)
ColumnWriterOptions::ColumnWriterOptions()
        : data_page_size(config::data_page_size),
          // Declaration order, which -Wreorder enforces under the -Werror that non-test builds use:
          // the gain is declared before the sample size in column_writer.h.
          //
          // Clamped, because a negative value would mean "keep the dictionary
          // whatever it measures". Tests reach that on purpose by setting the field
          // directly; an operator should not reach it by mis-typing a config.
          zstd_compression_dict_min_gain(std::max(0.0, config::zstd_compression_dict_min_gain)),
          // Signed config into an unsigned field: a negative value would wrap to 4G and turn the
          // cap into "no cap", making the dictionary the whole of the first eligible page -- up to
          // the 1MB a per-column page size allows, or a single oversized row.
          zstd_compression_dict_sample_bytes(static_cast<uint32_t>(
                  std::clamp<int64_t>(config::zstd_compression_dict_sample_bytes, 0, 1024 * 1024))) {}

#define INDEX_ADD_VALUES(index, data, size) \
    do {                                    \
        if (index != nullptr) {             \
            index->add_values(data, size);  \
        }                                   \
    } while (0)

#define INDEX_ADD_NULLS(index, count) \
    do {                              \
        if (index != nullptr) {       \
            index->add_nulls(count);  \
        }                             \
    } while (0)

using strings::Substitute;

class ByteIterator {
public:
    ByteIterator(const uint8_t* bytes, size_t size) : _bytes(bytes), _size(size) {}

    // Returns a pair consisting of the run length and the value of the run.
    std::pair<size_t, uint8_t> next() {
        if (UNLIKELY(_pos == _size)) {
            return std::pair<size_t, uint8_t>{0, 0};
        }
        size_t prev = _pos++;
        while (_pos < _size && _bytes[_pos] == _bytes[prev]) {
            ++_pos;
        }
        return std::pair<size_t, uint8_t>{_pos - prev, _bytes[prev]};
    }

private:
    const uint8_t* _bytes;
    const size_t _size;
    size_t _pos{0};
};

class NullMapRLEBuilder {
public:
    NullMapRLEBuilder() : _bitmap_buf(512), _rle_encoder(&_bitmap_buf, 1) {}

    explicit NullMapRLEBuilder(size_t reserve_bits)
            : _bitmap_buf(BitmapSize(reserve_bits)), _rle_encoder(&_bitmap_buf, 1) {}

    void add_run(bool value, size_t run) {
        _has_null |= value;
        _rle_encoder.Put(value, run);
    }

    // Returns whether the building nullmap contains NULL
    bool has_null() const { return _has_null; }

    OwnedSlice finish() {
        _rle_encoder.Flush();
        return _bitmap_buf.build();
    }

    void reset() {
        _has_null = false;
        _rle_encoder.Clear();
    }

    uint64_t size() { return _bitmap_buf.size(); }

private:
    bool _has_null{false};
    faststring _bitmap_buf;
    RleEncoder<bool> _rle_encoder;
};

class NullFlagsBuilder {
public:
    explicit NullFlagsBuilder(NullEncodingPB null_encoding) : NullFlagsBuilder(32 * 1024, null_encoding) {}

    explicit NullFlagsBuilder(size_t reserve_bits, NullEncodingPB null_encoding)
            : _null_map(reserve_bits), _null_encoding(null_encoding) {}

    void add_null_flags(const uint8_t* flags, size_t count) { _null_map.append(flags, count); }

    ALWAYS_INLINE bool has_null() const { return _has_null; }

    ALWAYS_INLINE void set_has_null(bool has_null) { _has_null = has_null; }

    OwnedSlice finish() {
        if (_null_encoding == NullEncodingPB::BITSHUFFLE_NULL) {
            size_t old_size = _null_map.size();
            _null_map.resize(ALIGN_UP(_null_map.size(), 8u));
            memset(_null_map.data() + old_size, 0, _null_map.size() - old_size);
            _encode_buf.resize(bitshuffle::compress_lz4_bound(_null_map.size(), sizeof(uint8_t), 0));
            int64_t r = bitshuffle::compress_lz4(_null_map.data(), _encode_buf.data(), _null_map.size(),
                                                 sizeof(uint8_t), 0);
            // Page format selection counts the original flags, without the codec's padding.
            _null_map.resize(old_size);
            if (r < 0) {
                LOG(ERROR) << "bitshuffle compress failed: " << bitshuffle_error_msg(r);
                return {};
            }
            // before build(), update buffer length to the actual compressed size
            _encode_buf.resize(r);
            return _encode_buf.build();
        } else if (_null_encoding == NullEncodingPB::LZ4_NULL) {
            const BlockCompressionCodec* codec = nullptr;
            CompressionTypePB type = CompressionTypePB::LZ4;
            Status status = get_block_compression_codec(type, &codec);
            if (!status.ok()) {
                LOG(ERROR) << "get codec failed, fail to encode null flags";
                return {};
            }
            _encode_buf.resize(codec->max_compressed_len(_null_map.size()));
            Slice origin_slice(_null_map);
            Slice compressed_slice(_encode_buf);
            BlockCompressionOptions compression_options;
            compression_options.lz4_acceleration = config::lz4_acceleration;
            status = codec->compress(origin_slice, &compressed_slice, compression_options);
            if (!status.ok()) {
                LOG(ERROR) << "compress null map failed";
                return {};
            }
            // _encode_buf must be resize to compressed slice's size
            _encode_buf.resize(compressed_slice.get_size());
            return _encode_buf.build();
        } else {
            LOG(ERROR) << "invalid null encoding:" << _null_encoding;
            return {};
        }
    }

    void reset() {
        _has_null = false;
        _null_map.clear();
        _encode_buf.clear();
    }

    size_t size() { return _null_map.size(); }

    size_t data_count() const {
        if (!_has_null) {
            return _null_map.size();
        }
        return SIMD::count_zero(_null_map.data(), _null_map.size());
    }

    NullEncodingPB null_encoding() { return _null_encoding; }

private:
    bool _has_null{false};
    faststring _null_map;
    faststring _encode_buf;
    NullEncodingPB _null_encoding;
};

class StringColumnWriter final : public ColumnWriter {
public:
    StringColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info,
                       std::unique_ptr<ScalarColumnWriter> column_writer);

    ~StringColumnWriter() override = default;

    Status init() override { return _scalar_column_writer->init(); };

    Status append(const Column& column) override;

    // Speculate char/varchar encoding and reset encoding
    void speculate_column_and_set_encoding(const Column& column);

    // Speculate char/varchar encoding. For dictionary encoding, |dict_bytes| is set to the size estimate of the
    // dictionary page of the distinct values in |bin_col| (0 when the column is too short to speculate on).
    EncodingTypePB speculate_string_encoding(const BinaryColumn& bin_col, size_t* dict_bytes);

    Status finish_current_page() override { return _scalar_column_writer->finish_current_page(); };

    uint64_t estimate_buffer_size() override { return _scalar_column_writer->estimate_buffer_size(); };

    // finish append data
    Status finish() override;

    Status write_data() override { return _scalar_column_writer->write_data(); };
    Status write_ordinal_index() override { return _scalar_column_writer->write_ordinal_index(); };
    Status write_zone_map() override { return _scalar_column_writer->write_zone_map(); };
    Status write_bitmap_index() override { return _scalar_column_writer->write_bitmap_index(); };
    void take_ordinal_index_builders(std::vector<DeferredOrdinalIndex>* out) override {
        _scalar_column_writer->take_ordinal_index_builders(out);
    }
    Status write_bloom_filter_index() override { return _scalar_column_writer->write_bloom_filter_index(); };
    Status write_inverted_index() override { return _scalar_column_writer->write_inverted_index(); };

    ordinal_t get_next_rowid() const override { return _scalar_column_writer->get_next_rowid(); };

    bool is_global_dict_valid() override { return _scalar_column_writer->is_global_dict_valid(); }

    uint64_t total_mem_footprint() const override { return _scalar_column_writer->total_mem_footprint(); }

    Status check_string_lengths(const Column& column);

private:
    std::unique_ptr<ScalarColumnWriter> _scalar_column_writer;
    bool _is_speculated = false;
    MutableColumnPtr _buf_column = nullptr;
};

class DictColumnWriter final : public ColumnWriter {
public:
    DictColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info,
                     std::unique_ptr<ScalarColumnWriter> column_writer);

    ~DictColumnWriter() override = default;

    Status init() override { return _scalar_column_writer->init(); };

    Status append(const Column& column) override;

    // Speculate encoding and reset encoding
    Status speculate_column_and_set_encoding(const Column& column);

    // Speculate encoding
    template <LogicalType Type>
    inline EncodingTypePB speculate_encoding(const Column& column);

    Status finish_current_page() override { return _scalar_column_writer->finish_current_page(); };

    uint64_t estimate_buffer_size() override { return _scalar_column_writer->estimate_buffer_size(); };

    // finish append data
    Status finish() override;

    Status write_data() override { return _scalar_column_writer->write_data(); };
    Status write_ordinal_index() override { return _scalar_column_writer->write_ordinal_index(); };
    Status write_zone_map() override { return _scalar_column_writer->write_zone_map(); };
    Status write_bitmap_index() override { return _scalar_column_writer->write_bitmap_index(); };
    void take_ordinal_index_builders(std::vector<DeferredOrdinalIndex>* out) override {
        _scalar_column_writer->take_ordinal_index_builders(out);
    }
    Status write_bloom_filter_index() override { return _scalar_column_writer->write_bloom_filter_index(); };

    ordinal_t get_next_rowid() const override { return _scalar_column_writer->get_next_rowid(); };

    bool is_global_dict_valid() override { return _scalar_column_writer->is_global_dict_valid(); }

    uint64_t total_mem_footprint() const override { return _scalar_column_writer->total_mem_footprint(); }

private:
    std::unique_ptr<ScalarColumnWriter> _scalar_column_writer;
    bool _is_speculated = false;
    MutableColumnPtr _buf_column = nullptr;
};

StatusOr<std::unique_ptr<ColumnWriter>> ColumnWriter::create(const ColumnWriterOptions& opts,
                                                             const TabletColumn* column, WritableFile* wfile) {
    TypeInfoPtr type_info = get_type_info(*column);
    DCHECK(type_info.get() != nullptr);
    if (is_string_type(delegate_type(column->type()))) {
        ColumnWriterOptions str_opts = opts;
        str_opts.need_speculate_encoding = true;
        str_opts.field_name = column->name();
        auto column_writer = std::make_unique<ScalarColumnWriter>(str_opts, type_info, wfile);
        return std::make_unique<StringColumnWriter>(str_opts, std::move(type_info), std::move(column_writer));
    } else if (enable_non_string_column_dict_encoding() &&
               numeric_types_support_dict_encoding(delegate_type(column->type()))) {
        DCHECK(column->type() != TYPE_VARCHAR);
        DCHECK(column->type() != TYPE_CHAR);
        ColumnWriterOptions dict_opts = opts;
        dict_opts.need_speculate_encoding = true;
        auto column_writer = std::make_unique<ScalarColumnWriter>(dict_opts, type_info, wfile);
        return std::make_unique<DictColumnWriter>(dict_opts, std::move(type_info), std::move(column_writer));
    } else if (is_object_type(column->type())) {
        auto column_writer = std::make_unique<ScalarColumnWriter>(opts, type_info, wfile);
        if (column->type() == TYPE_JSON) {
            auto object_writer = std::make_unique<ObjectColumnWriter>(opts, type_info, std::move(column_writer));
            return create_json_column_writer(opts, std::move(type_info), wfile, std::move(object_writer));
        } else {
            return std::make_unique<ObjectColumnWriter>(opts, std::move(type_info), std::move(column_writer));
        }
    } else if (is_scalar_field_type(delegate_type(column->type()))) {
        ColumnWriterOptions str_opts = opts;
        str_opts.field_name = column->name();
        return std::make_unique<ScalarColumnWriter>(str_opts, std::move(type_info), wfile);
    } else {
        switch (column->type()) {
        case LogicalType::TYPE_ARRAY:
            return create_array_column_writer(opts, std::move(type_info), column, wfile);
        case LogicalType::TYPE_MAP:
            return create_map_column_writer(opts, std::move(type_info), column, wfile);
        case LogicalType::TYPE_STRUCT:
            return create_struct_column_writer(opts, std::move(type_info), column, wfile);
        default:
            return Status::NotSupported("unsupported type for ColumnWriter: " + std::to_string(type_info->type()));
        }
    }
}

///////////////////////////////////////////////////////////////////////////////////

ScalarColumnWriter::ScalarColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info, WritableFile* wfile)
        : ColumnWriter(std::move(type_info), opts.meta->length(), opts.meta->is_nullable()),
          _opts(opts),
          _wfile(wfile),
          _curr_page_format(_opts.page_format) {
    // these opts.meta fields should be set by client
    DCHECK(opts.meta->has_column_id());
    DCHECK(opts.meta->has_unique_id());
    DCHECK(opts.meta->has_type());
    DCHECK(opts.meta->has_length());
    DCHECK(opts.meta->has_encoding());
    DCHECK(opts.meta->has_compression());
    DCHECK(opts.meta->has_is_nullable());
    DCHECK(wfile != nullptr);
    // Only fixed-length values. String, binary and object types write a Slice per row, built from the row's value: an
    // empty string or a default object for a NULL row that NullableColumn::append_nulls() made, the old value for one
    // that set_null() made.
    const LogicalType type = this->type_info()->type();
    _zero_null_slots = opts.zero_null_slots && is_nullable() && !is_string_type(type) && !is_binary_type(type) &&
                       !is_object_type(type) && this->type_info()->size() <= kNullSlotBlockBytes;
}

ScalarColumnWriter::~ScalarColumnWriter() {
    // delete all pages
    Page* page = _pages.head;
    while (page != nullptr) {
        Page* next_page = page->next;
        delete page;
        page = next_page;
    }
}

Status ScalarColumnWriter::init() {
    RETURN_IF_ERROR(
            get_block_compression_codec(_opts.meta->compression(), &_compress_codec, _opts.meta->compression_level()));

    if (!_opts.need_speculate_encoding) {
        auto st = set_encoding(_opts.meta->encoding());
        CHECK(st.ok()) << st;
    }
    // create ordinal builder
    _ordinal_index_builder = std::make_unique<OrdinalIndexWriter>();
    // create null bitmap builder
    if (is_nullable()) {
        _null_map_builder_v1 = std::make_unique<NullMapRLEBuilder>();
        NullEncodingPB default_null_encoding = NullEncodingPB::BITSHUFFLE_NULL;
        if (config::null_encoding == 1) {
            default_null_encoding = NullEncodingPB::LZ4_NULL;
        }
        _null_map_builder_v2 = std::make_unique<NullFlagsBuilder>(default_null_encoding);
    }
    if (_opts.need_zone_map) {
        _has_index_builder = true;
        _zone_map_index_builder = ZoneMapIndexWriter::create(type_info());
        if (_opts.zone_map_truncate_string) {
            _zone_map_index_builder->enable_truncate_string();
        }
    }
    if (_opts.need_bitmap_index) {
        _has_index_builder = true;
        RETURN_IF_ERROR(BitmapIndexWriter::create(_type_info, &_bitmap_index_builder));
    }
    if (_opts.need_bloom_filter) {
        _has_index_builder = true;
        BloomFilterOptions bf_options;
        if (_opts.tablet_index.contains(NGRAMBF)) {
            bf_options.use_ngram = true;
            const TabletIndex& ngram_bf_index = _opts.tablet_index[NGRAMBF];
            const std::map<std::string, std::string>& index_properties = ngram_bf_index.index_properties();
            auto it = index_properties.find(GRAM_NUM_KEY);
            if (it != index_properties.end()) {
                // Found the key "gram_num"
                const std::string& gram_num = it->second; // The value corresponding to the key "gram_num"
                bf_options.gram_num = std::stoi(gram_num);
            }
            it = index_properties.find(FPP_KEY);
            if (it != index_properties.end()) {
                // Found the key "bloom_filter_fpp"
                const std::string& fpp = it->second; // The value corresponding to the key "bloom_filter_fpp"
                bf_options.fpp = std::stod(fpp);
            }
            it = index_properties.find(CASE_SENSITIVE_KEY);
            if (it != index_properties.end()) {
                // Found the key "case_sensitive"
                const std::string& case_sensitive = it->second; // The value corresponding to the key "case_sensitive"
                bf_options.case_sensitive = (case_sensitive == "true");
            }
        }
        RETURN_IF_ERROR(BloomFilterIndexWriter::create(bf_options, _type_info, &_bloom_filter_index_builder));
    }
#ifndef __APPLE__
    if (_opts.need_inverted_index) {
        _has_index_builder = true;
        TabletIndex& inverted_tablet_index = _opts.tablet_index.at(GIN);

        ASSIGN_OR_RETURN(auto imp_type, get_inverted_imp_type(inverted_tablet_index))
        ASSIGN_OR_RETURN(auto inverted_plugin, InvertedPluginFactory::get_plugin(imp_type))
        RETURN_IF_ERROR(inverted_plugin->create_inverted_index_writer(
                _type_info, _opts.field_name, _opts.standalone_index_file_paths.at(GIN), &inverted_tablet_index,
                &_inverted_index_builder));
        if (_inverted_index_builder != nullptr) {
            RETURN_IF_ERROR(_inverted_index_builder->init());
        }
    }
#endif
    return Status::OK();
}

uint64_t ScalarColumnWriter::estimate_buffer_size() {
    uint64_t size = _data_size;
    // In string type _page_builder in speculating may nullptr
    if (_page_builder != nullptr) {
        size += _page_builder->size();
    }
    if (is_nullable()) {
        size += _null_map_builder_v1->has_null() ? _null_map_builder_v1->size() : 0;
        size += _null_map_builder_v2->has_null() ? _null_map_builder_v2->size() : 0;
    }
    size += _ordinal_index_builder->size();
    if (_zone_map_index_builder != nullptr) {
        size += _zone_map_index_builder->size();
    }
    if (_bitmap_index_builder != nullptr) {
        size += _bitmap_index_builder->size();
    }
    if (_bloom_filter_index_builder != nullptr) {
        size += _bloom_filter_index_builder->size();
    }
#ifndef __APPLE__
    if (_inverted_index_builder != nullptr) {
        size += _inverted_index_builder->size();
    }
#endif
    // The retained dictionary sample is pending output like everything above: write_data()
    // persists it as the dictionary page (whose size the sample bounds). Leaving it out lets a
    // wide table pass the flush checks and then overshoot max_segment_file_size by roughly one
    // dictionary page per nominated column.
    size += _zstd_compression_dict_sample.size();
    return size;
}

Status ScalarColumnWriter::finish() {
    if (_encoding_info->encoding() == DICT_ENCODING && _opts.global_dict != nullptr) {
        _is_global_dict_valid = _page_builder->is_valid_global_dict(_opts.global_dict);
    } else {
        _is_global_dict_valid = false;
    }
    RETURN_IF_ERROR(finish_current_page());
    _opts.meta->set_num_rows(_next_rowid);
    _opts.meta->set_total_mem_footprint(_total_mem_footprint);
    return Status::OK();
}

Status ScalarColumnWriter::write_data() {
    // dict will be load before data,
    // so write column dict first
    if (_encoding_info->encoding() == DICT_ENCODING) {
        faststring* dict_body = _page_builder->get_dictionary_page();
        if (UNLIKELY(dict_body == nullptr)) {
            return Status::InternalError("dictionary page is nullptr");
        }

        PageFooterPB footer;
        footer.set_type(DICTIONARY_PAGE);
        footer.set_uncompressed_size(dict_body->size());
        if (_encoding_info->type() == TYPE_CHAR || _encoding_info->type() == TYPE_VARCHAR ||
            _encoding_info->type() == TYPE_JSON) {
            footer.mutable_dict_page_footer()->set_encoding(PLAIN_ENCODING);
        } else {
            footer.mutable_dict_page_footer()->set_encoding(BIT_SHUFFLE);
        }

        PagePointer dict_pp;
        std::vector<Slice> body{Slice(*dict_body)};
        RETURN_IF_ERROR(PageIO::compress_and_write_page(_compress_codec, _opts.compression_min_space_saving, _wfile,
                                                        body, footer, &dict_pp));
        dict_pp.to_proto(_opts.meta->mutable_dict_page());
    }
    _opts.meta->set_all_dict_encoded(_page_builder->all_dict_encoded());

    // persist the per-column compression dictionary page. It is a no-dict,
    // self-decodable DICTIONARY_PAGE holding the raw sample bytes, read back on
    // the read path to build the DDict. Gated on _cdict_used so a column that
    // built a dict but never actually dict-compressed any page writes nothing.
    // A PLAIN compression dict column never enters the DICT_ENCODING branch above, so the two
    // dict pages never coexist.
    if (_cdict_used) {
        DCHECK(!_zstd_compression_dict_sample.empty());
        PageFooterPB zstd_compression_dict_footer;
        zstd_compression_dict_footer.set_type(DICTIONARY_PAGE);
        zstd_compression_dict_footer.set_uncompressed_size(_zstd_compression_dict_sample.size());
        zstd_compression_dict_footer.mutable_dict_page_footer()->set_encoding(PLAIN_ENCODING);

        PagePointer zstd_compression_dict_pp;
        std::vector<Slice> zstd_compression_dict_body{Slice(_zstd_compression_dict_sample)};
        RETURN_IF_ERROR(PageIO::compress_and_write_page(_compress_codec, _opts.compression_min_space_saving, _wfile,
                                                        zstd_compression_dict_body, zstd_compression_dict_footer,
                                                        &zstd_compression_dict_pp));
        zstd_compression_dict_pp.to_proto(_opts.meta->mutable_zstd_compression_dict_page());
        StorageMetrics::instance()->zstd_compression_dict_pages_written.increment(1);
        StorageMetrics::instance()->zstd_compression_dict_bytes.increment(zstd_compression_dict_pp.size);
    }

    Page* page = _pages.head;
    while (page != nullptr) {
        RETURN_IF_ERROR(_write_data_page(page));
        Page* last_page = page;
        page = page->next;
        delete last_page;
        _pages.head = page;
    }
    return Status::OK();
}

// This method should be called when _page_builder is empty
inline Status ScalarColumnWriter::set_encoding(const EncodingTypePB& encoding) {
    if (_encoding_info != nullptr && _encoding_info->encoding() == encoding) {
        return Status::OK();
    }
    if (_page_builder != nullptr && _page_builder->size() != 0) {
        return Status::InternalError("reset encoding failed.");
    }
    PageBuilder* page_builder = nullptr;
    RETURN_IF_ERROR(EncodingInfo::get(type_info()->type(), encoding, &_encoding_info));
    _opts.meta->set_encoding(_encoding_info->encoding());
    PageBuilderOptions opts;
    opts.data_page_size = _opts.data_page_size;
    RETURN_IF_ERROR(_encoding_info->create_page_builder(opts, &page_builder));
    if (page_builder == nullptr) {
        return Status::NotSupported(strings::Substitute("Failed to create page builder for type $0 and encoding $1",
                                                        type_info()->type(), _opts.meta->encoding()));
    }
    // should store more concrete encoding type instead of DEFAULT_ENCODING
    // because the default encoding of a data type can be changed in the future
    DCHECK_NE(_opts.meta->encoding(), DEFAULT_ENCODING);
    _page_builder.reset(page_builder);
    return Status::OK();
}

void ScalarColumnWriter::reserve_dictionary(size_t bytes) {
    if (_page_builder != nullptr) {
        _page_builder->reserve_dictionary(bytes);
    }
}

Status ScalarColumnWriter::write_ordinal_index() {
    return _ordinal_index_builder->finish(_wfile, _opts.meta->add_indexes());
}

Status ScalarColumnWriter::write_zone_map() {
    if (_zone_map_index_builder != nullptr) {
        return _zone_map_index_builder->finish(_wfile, _opts.meta->add_indexes());
    }
    return Status::OK();
}

// Give up the ordinal-index builder so the rest of this writer can be destroyed on schedule. The
// meta pointer travels with it because write_ordinal_index() records the page pointer through
// _opts.meta, and by the time the region is written this writer is gone.
void ScalarColumnWriter::take_ordinal_index_builders(std::vector<DeferredOrdinalIndex>* out) {
    out->push_back({std::move(_ordinal_index_builder), _opts.meta});
}

Status ScalarColumnWriter::write_bitmap_index() {
    if (_bitmap_index_builder != nullptr) {
        return _bitmap_index_builder->finish(_wfile, _opts.meta->add_indexes());
    }
    return Status::OK();
}

Status ScalarColumnWriter::write_bloom_filter_index() {
    if (_bloom_filter_index_builder != nullptr) {
        return _bloom_filter_index_builder->finish(_wfile, _opts.meta->add_indexes());
    }
    return Status::OK();
}

Status ScalarColumnWriter::write_inverted_index() {
#ifndef __APPLE__
    if (_inverted_index_builder != nullptr) {
        return _inverted_index_builder->finish(_wfile, _opts.meta);
    }
#endif
    return Status::OK();
}

// write a data page into file and update ordinal index
Status ScalarColumnWriter::_write_data_page(Page* page) {
    PagePointer pp;
    std::vector<Slice> compressed_body;
    compressed_body.reserve(page->data.size());
    for (auto& data : page->data) {
        compressed_body.push_back(data.slice());
    }
    RETURN_IF_ERROR(PageIO::write_page(_wfile, compressed_body, page->footer, &pp));
    _ordinal_index_builder->append_entry(page->footer.data_page_footer().first_ordinal(), pp);
    return Status::OK();
}

int ScalarColumnWriter::_effective_compression_level() const {
    return (_opts.meta != nullptr && _opts.meta->has_compression_level() && _opts.meta->compression_level() > 0)
                   ? _opts.meta->compression_level()
                   : -1;
}

Status ScalarColumnWriter::finish_current_page() {
    if (_zone_map_index_builder != nullptr) {
        RETURN_IF_ERROR(_zone_map_index_builder->flush());
    }

    if (_bloom_filter_index_builder != nullptr) {
        RETURN_IF_ERROR(_bloom_filter_index_builder->flush());
    }

    // build data page body : encoded values + [nullmap]
    std::vector<Slice> body;
    faststring* encoded_values = _page_builder->finish();
    body.emplace_back(*encoded_values);

    OwnedSlice nullmap;
    if (is_nullable() && _curr_page_format == 1) {
        if (_null_map_builder_v1->has_null()) {
            nullmap = _null_map_builder_v1->finish();
            body.push_back(nullmap.slice());
        }
    } else if (is_nullable() && (_curr_page_format == 2)) {
        DCHECK_EQ(_page_builder->count(), _null_map_builder_v2->size());
        DCHECK_EQ(_null_map_builder_v2->size(), _next_rowid - _first_rowid);
        if (_null_map_builder_v2->has_null()) {
            nullmap = _null_map_builder_v2->finish();
            if (!nullmap.is_loaded()) {
                return Status::Corruption("encode null flags failed");
            }
            body.push_back(nullmap.slice());
        }
    }

    // prepare data page footer
    std::unique_ptr<Page> page(new Page());
    page->footer.set_type(DATA_PAGE);
    page->footer.set_uncompressed_size(Slice::compute_total_size(body));
    starrocks::DataPageFooterPB* data_page_footer = page->footer.mutable_data_page_footer();
    data_page_footer->set_first_ordinal(_first_rowid);
    data_page_footer->set_num_values(_next_rowid - _first_rowid);
    data_page_footer->set_nullmap_size(nullmap.slice().size);
    data_page_footer->set_format_version(_curr_page_format);
    data_page_footer->set_corresponding_element_ordinal(_element_ordinal);
    if (is_nullable() && _curr_page_format >= 2) {
        // for page format v2 or above, use the encoding type of config::null_encoding
        data_page_footer->set_null_encoding(_null_map_builder_v2->null_encoding());
    }
    // lazily build the per-column compression dictionary from the first eligible
    // page's encoded values, BEFORE compressing this page, so page 0 itself is
    // dict-compressed. Building it is best-effort: a build failure leaves the column
    // without a dictionary and the flush goes on. Compressing against one is not --
    // once a dictionary exists, a failure to compress a page with it, or to write the
    // dictionary page in write_data(), fails the flush like any other write error.
    // Both plain variants qualify. PLAIN_ENCODING_DELTA_OFFSET (picked for high-cardinality strings
    // when enable_binary_plain_delta_offset is on) differs from PLAIN_ENCODING only in what the offset
    // trailer stores -- deltas instead of absolutes -- at the same size and position inside the encoded
    // values, and the dictionary is raw content, so the sample is equally usable. The read path cannot
    // tell them apart either: the dictionary is applied at the codec layer, before any page decoder
    // exists. Excluding it would have made the whole feature a silent no-op for exactly the columns it
    // targets whenever that switch is on. DICT_ENCODING is still excluded, deliberately: those values
    // are already deduplicated.
    const auto encoding = _encoding_info != nullptr ? _encoding_info->encoding() : DEFAULT_ENCODING;
    if (_opts.use_zstd_compression && !_zstd_compression_dict_ready && !_zstd_compression_dict_abandoned &&
        _compress_codec != nullptr && _compress_codec->type() == CompressionTypePB::ZSTD && _encoding_info != nullptr &&
        (encoding == PLAIN_ENCODING || encoding == PLAIN_ENCODING_DELTA_OFFSET) && _page_builder->count() > 0 &&
        _opts.zstd_compression_dict_sample_bytes > 0 &&
        encoded_values->size() >= static_cast<size_t>(config::zstd_compression_dict_min_sample_bytes)) {
        // The first data page is always format v2 -- the format only drops to v1 when the
        // PREVIOUS page was mostly nulls -- so even an all-null first page arrives here with
        // non-empty encoded values to sample, because v2 puts null rows into the page builder.
        // This says nothing about frames: the sampling page and every trial page after it are
        // written without the dictionary, so a dictionary-compressed page is always preceded by
        // plain ones. That is safe for its own reason, which nodict_frame_decodes_under_ddict
        // pins: a no-dict frame decodes identically whether or not a raw-content dictionary is
        // referenced.
        DCHECK(_first_rowid != 0 || _curr_page_format == 2);
        size_t sample_len = std::min<size_t>(encoded_values->size(), _opts.zstd_compression_dict_sample_bytes);
        _zstd_compression_dict_sample.assign(reinterpret_cast<const char*>(encoded_values->data()), sample_len);
        auto cdict_or =
                compression::ZstdCDict::create(Slice(_zstd_compression_dict_sample), _effective_compression_level());
        if (cdict_or.ok()) {
            _compression_cdict = std::move(cdict_or.value());
            _zstd_compression_dict_ready = true;
            // This page is the sample; compressing it against itself would be both
            // free and meaningless; it goes out plain and the NEXT page decides
            // whether the dictionary is worth keeping.
            _sampling_page = true;
        } else {
            // Degrade for the whole column, not just this page: retrying on every later page
            // would rebuild a dictionary that just failed and would count the fallback once per
            // page, where the metric is documented as once per column per segment.
            _zstd_compression_dict_sample.clear();
            _zstd_compression_dict_abandoned = true;
            StorageMetrics::instance()->zstd_compression_dict_build_fallback.increment(1);
        }
    }
    const compression::ZstdCDict* cdict = _zstd_compression_dict_ready ? _compression_cdict.get() : nullptr;
    if (_sampling_page) {
        // The dictionary was sampled from this very page. Compressing it against
        // itself would collapse it to almost nothing and would prove nothing about
        // the rest of the column, so this page goes out plain. That is safe: the
        // reader decodes a no-dict frame identically whether or not a raw-content
        // dictionary is referenced.
        _sampling_page = false;
        cdict = nullptr;
    }

    // trying to compress page body
    faststring compressed_body;
    if (cdict != nullptr && !_zstd_compression_dict_proven) {
        // Trial. Compress both ways, keep the PLAIN result so the decision stays
        // reversible, and accumulate over several pages before deciding. Whether a
        // dictionary pays is a property of the data, so it is measured rather than
        // guessed from row length or page size.
        faststring dict_body;
        RETURN_IF_ERROR(PageIO::compress_page_body(_compress_codec, _opts.compression_min_space_saving, body,
                                                   &compressed_body, nullptr));
        RETURN_IF_ERROR(PageIO::compress_page_body(_compress_codec, _opts.compression_min_space_saving, body,
                                                   &dict_body, cdict));
        // compress_page_body returns an empty body when compressing did not save
        // enough to be worth it; that case means "the uncompressed size".
        const uint64_t raw_size = Slice::compute_total_size(body);
        _zstd_compression_dict_trial_with += dict_body.size() == 0 ? raw_size : dict_body.size();
        _zstd_compression_dict_trial_without += compressed_body.size() == 0 ? raw_size : compressed_body.size();
        cdict = nullptr; // this page goes out plain whichever way the trial lands

        if (++_zstd_compression_dict_trial_pages >= kZstdDictTrialPages) {
            _zstd_compression_dict_proven = true;
            // Signed on purpose: a dictionary that made the pages BIGGER has to be able to fail
            // this test, and a saving floored at zero cannot express that -- it would pass any
            // margin of zero or less.
            const int64_t saved = static_cast<int64_t>(_zstd_compression_dict_trial_without) -
                                  static_cast<int64_t>(_zstd_compression_dict_trial_with);
            // One condition: the saving has to be large, not merely real, and it has to exist at
            // all -- a dictionary that broke even is pure cost, a page of its own plus a load per
            // segment on every read. A negative margin is the one exception: it is not reachable
            // from config (the value is floored at zero there) and means "keep the dictionary
            // whatever the measurement says", which is how the roundtrip test gets the dictionary
            // path to run on data that would rightly decline one.
            // The other half of the rule is structural rather than arithmetic -- a column too
            // short to finish the trial never gets a dictionary at all, which is the
            // right answer for it, because the dictionary page is roughly a page in
            // size and cannot pay for itself over a handful.
            const double min_gain = _opts.zstd_compression_dict_min_gain;
            const bool worth_the_margin =
                    (min_gain < 0.0 || saved > 0) &&
                    static_cast<double>(saved) >= static_cast<double>(_zstd_compression_dict_trial_without) * min_gain;
            if (!worth_the_margin) {
                _compression_cdict.reset();
                _zstd_compression_dict_sample.clear();
                _zstd_compression_dict_ready = false;
                _zstd_compression_dict_abandoned = true;
                StorageMetrics::instance()->zstd_compression_dict_build_fallback.increment(1);
            }
        }
    } else {
        RETURN_IF_ERROR(PageIO::compress_page_body(_compress_codec, _opts.compression_min_space_saving, body,
                                                   &compressed_body, cdict));
    }
    if (compressed_body.size() == 0) {
        // page body is uncompressed
        double space_saving =
                1.0 - static_cast<double>(encoded_values->size()) / static_cast<double>(encoded_values->capacity());
        // when the page is first compressed by bitshuffle, the compression effect of lz4 is not obvious.
        // Then the compressed page (may be much larger then the actual size,
        // e.g. the page is 6K, but the compressed page allocated is 256K),
        // is swaped to the encoded_values for opt the memory allocation.
        // In this scenario, the page is all 256K, bug actual data size is 6K.
        // So, we should shrink the page to the right size.
        // A plain page whose buffer has room for the next pages is also shrunk when its size takes a smaller allocator
        // size class than its buffer, the memory the page holds until the segment is written.
        if (space_saving >= _opts.compression_min_space_saving ||
            _page_builder->shrinking_saves_a_size_class(*encoded_values)) {
            encoded_values->shrink_to_fit();
        }

        page->data.emplace_back(encoded_values->build());
        page->data.emplace_back(std::move(nullmap));
        // Move the ownership of the internal storage of |compressed_body| to |encoded_values|,
        // in order to reduce the internal memory allocations/deallocations of |_page_builder|.
        encoded_values->swap(compressed_body);
    } else {
        // page body is compressed
        page->data.emplace_back(compressed_body.build());
        if (cdict != nullptr) {
            // This page was actually compressed referencing the compression dict, so
            // the dict page must be persisted (gate for write_data()).
            _cdict_used = true;
        }
    }

    _push_back_page(page.release());

    if (is_nullable()) {
        size_t num_data = (_curr_page_format == 1) ? _page_builder->count() : _null_map_builder_v2->data_count();
        size_t num_null = data_page_footer->num_values() - num_data;
        // If more than 80% of the current page is NULL records, using format 1 for the next page,
        // otherwise using format 2.
        _curr_page_format = (num_null > 4 * num_data) ? 1 : 2;
    }
    if (is_nullable()) {
        _null_map_builder_v1->reset();
        _null_map_builder_v2->reset();
    }
    _page_builder->reset();
    _first_rowid = _next_rowid;

    return Status::OK();
}

Status ScalarColumnWriter::append(const Column& column) {
    _total_mem_footprint += column.byte_size();
    // Currently, ColumnWriter does not support null-only columns
    const uint8_t* null = ColumnHelper::get_null_data_ptr(&column);
    const Column* data_column = ColumnHelper::get_data_column(&column);
    const uint8_t* ptr;
    // TODO: Remove slice cache from column writer
    if (data_column->is_binary()) {
        down_cast<const BinaryColumn*>(data_column)->build_slices(_slice_buf);
        ptr = reinterpret_cast<const uint8_t*>(_slice_buf.data());
    } else if (data_column->is_geo()) {
        const auto* geo = down_cast<const GeoColumn*>(data_column);
        DCHECK(geo->descriptor().type == *get_geo_type_descriptor(_type_info.get()));
        geo->build_slices(_slice_buf);
        ptr = reinterpret_cast<const uint8_t*>(_slice_buf.data());
    } else {
        RawDataVisitor visitor;
        RETURN_IF_ERROR(data_column->accept(&visitor));
        ptr = visitor.result();
    }
    return _append(ptr, null, column.size(), column.has_null());
}

Status ScalarColumnWriter::append(const Column& column, const Buffer<Slice>& data) {
    _total_mem_footprint += column.byte_size();
    // Currently, ColumnWriter does not support null-only columns
    const auto* null = ColumnHelper::get_null_data_ptr(&column);
    const auto* ptr = reinterpret_cast<const uint8_t*>(data.data());
    return _append(ptr, null, column.size(), column.has_null());
}

Status ScalarColumnWriter::append_array_offsets(const Column& column) {
    _total_mem_footprint += column.byte_size();

    // Write offset column, it's only used in ArrayColumn
    // [1, 2, 3], [4, 5, 6]
    // In memory, it will be transformed by actual offset(0, 3, 6)
    // In disk, offset is stored as length array(3, 3)
    auto& offsets = down_cast<const UInt32Column&>(column);
    auto& data = offsets.immutable_data();

    std::vector<uint32_t> array_size;
    raw::make_room(&array_size, offsets.size() - 1);

    for (size_t i = 0; i < offsets.size() - 1; ++i) {
        array_size[i] = data[i + 1] - data[i];
    }

    const auto* raw_data = reinterpret_cast<const uint8_t*>(array_size.data());
    const size_t field_size = type_info()->size();
    size_t remaining = array_size.size();
    size_t offset_ordinal = 0;
    while (remaining > 0) {
        bool page_full = false;
        size_t num_written = 0;
        num_written = _page_builder->add(raw_data, remaining);
        page_full = num_written < remaining;

        _next_rowid += num_written;
        raw_data += field_size * num_written;
        _previous_ordinal += data[offset_ordinal + num_written] - data[offset_ordinal];
        offset_ordinal += num_written;
        if (page_full) {
            RETURN_IF_ERROR(finish_current_page());
            _element_ordinal = _previous_ordinal;
        }
        remaining -= num_written;
    }
    return Status::OK();
}

namespace {

// The word a value of N bytes is read and written in: the widest unsigned type that divides N.
template <size_t N>
using NullSlotWord =
        std::conditional_t<N % 8 == 0, uint64_t,
                           std::conditional_t<N % 4 == 0, uint32_t, std::conditional_t<N % 2 == 0, uint16_t, uint8_t>>>;

// Whether a NULL row among |count| values of N bytes holds anything but zero. ORs the words of the NULL rows under a
// mask, with no branch on the NULL flags, so the compiler can vectorize it.
template <size_t N>
bool null_slots_hold_bytes(const uint8_t* src, const uint8_t* null_flags, size_t count) {
    using Word = NullSlotWord<N>;
    constexpr size_t kWords = N / sizeof(Word);
    Word bits = 0;
    for (size_t i = 0; i < count; i++) {
        const auto mask = static_cast<Word>(Word(0) - static_cast<Word>(null_flags[i] != 0));
        for (size_t w = 0; w < kWords; w++) {
            Word value;
            memcpy(&value, src + i * N + w * sizeof(Word), sizeof(Word));
            bits = static_cast<Word>(bits | (value & mask));
        }
    }
    return bits != 0;
}

// Copies |count| values of N bytes from |src| to |dst| with the values of NULL rows set to zero. Branch-free.
template <size_t N>
void copy_zeroing_null_slots(const uint8_t* src, const uint8_t* null_flags, size_t count, uint8_t* dst) {
    using Word = NullSlotWord<N>;
    constexpr size_t kWords = N / sizeof(Word);
    for (size_t i = 0; i < count; i++) {
        const auto mask = static_cast<Word>(Word(0) - static_cast<Word>(null_flags[i] == 0));
        for (size_t w = 0; w < kWords; w++) {
            Word value;
            memcpy(&value, src + i * N + w * sizeof(Word), sizeof(Word));
            value = static_cast<Word>(value & mask);
            memcpy(dst + i * N + w * sizeof(Word), &value, sizeof(Word));
        }
    }
}

template <size_t N>
bool zero_null_slots(const uint8_t* src, const uint8_t* null_flags, size_t count, uint8_t* dst) {
    if (!null_slots_hold_bytes<N>(src, null_flags, count)) {
        return false;
    }
    copy_zeroing_null_slots<N>(src, null_flags, count, dst);
    return true;
}

} // namespace

bool ScalarColumnWriter::zero_null_slots_of_block(const uint8_t* src, const uint8_t* null_flags, size_t count,
                                                  size_t field_size, uint8_t* dst) {
    switch (field_size) {
    case 1:
        return zero_null_slots<1>(src, null_flags, count, dst);
    case 2:
        return zero_null_slots<2>(src, null_flags, count, dst);
    case 3:
        return zero_null_slots<3>(src, null_flags, count, dst);
    case 4:
        return zero_null_slots<4>(src, null_flags, count, dst);
    case 8:
        return zero_null_slots<8>(src, null_flags, count, dst);
    case 12:
        return zero_null_slots<12>(src, null_flags, count, dst);
    case 16:
        return zero_null_slots<16>(src, null_flags, count, dst);
    case 32:
        return zero_null_slots<32>(src, null_flags, count, dst);
    default:
        break;
    }
    bool holds_bytes = false;
    for (size_t i = 0; i < count && !holds_bytes; i++) {
        if (null_flags[i] != 0) {
            const uint8_t* value = src + i * field_size;
            holds_bytes = std::any_of(value, value + field_size, [](uint8_t b) { return b != 0; });
        }
    }
    if (!holds_bytes) {
        return false;
    }
    memcpy(dst, src, count * field_size);
    for (size_t i = 0; i < count; i++) {
        if (null_flags[i] != 0) {
            memset(dst + i * field_size, 0, field_size);
        }
    }
    return true;
}

size_t ScalarColumnWriter::_add_values_zeroing_null_slots(const uint8_t* data, const uint8_t* null_flags, size_t count,
                                                          size_t field_size) {
    // The page builder copies or encodes the values inside add(), so the same block serves every add().
    alignas(64) uint8_t block[kNullSlotBlockBytes];
    const size_t rows_per_block = kNullSlotBlockBytes / field_size;
    size_t num_written = 0;
    while (num_written < count) {
        const size_t num_rows = std::min(count - num_written, rows_per_block);
        const uint8_t* values = data + num_written * field_size;
        const uint8_t* flags = null_flags + num_written;
        // A block without NULL rows, or whose NULL rows already hold zero, goes to the page builder as it is.
        if (memchr(flags, 1, num_rows) != nullptr &&
            zero_null_slots_of_block(values, flags, num_rows, field_size, block)) {
            values = block;
        }
        const size_t num_added = _page_builder->add(values, num_rows);
        num_written += num_added;
        if (num_added < num_rows) {
            break;
        }
    }
    return num_written;
}

Status ScalarColumnWriter::_append(const uint8_t* data, const uint8_t* null_flags, size_t count, bool has_null) {
    const size_t field_size = type_info()->size();
    size_t remaining = count;
    while (remaining > 0) {
        bool page_full = false;
        bool has_null_in_page = false;
        size_t num_written = 0;
        if (_curr_page_format == 2) {
            // A v2 page encodes the value slot of every row, and that of a NULL row holds whatever the column's
            // memory held. Hand the page builder those slots zeroed where they hold anything else.
            if (_zero_null_slots && has_null) {
                num_written = _add_values_zeroing_null_slots(data, null_flags, remaining, field_size);
            } else {
                num_written = _page_builder->add(data, remaining);
            }
            page_full = num_written < remaining;
            if (_null_map_builder_v2 != nullptr) {
                _null_map_builder_v2->add_null_flags(null_flags, num_written);
                // The input data may be split into multiple pages, so |has_null| is true does
                // not mean the current page has null, |null_flags| must be checked.
                has_null_in_page = has_null && (nullptr != memchr(null_flags, 1, num_written));
                has_null_in_page |= _null_map_builder_v2->has_null();
                _null_map_builder_v2->set_has_null(has_null_in_page);
            }
        } else if (!has_null) {
            num_written = _page_builder->add(data, remaining);
            page_full = num_written < remaining;
            if (_null_map_builder_v1 != nullptr) {
                _null_map_builder_v1->add_run(false, num_written);
            }
        } else {
            const uint8_t* ptr = data;
            ByteIterator iter(null_flags, std::min(remaining, _opts.data_page_size / field_size));
            for (auto pair = iter.next(); pair.first > 0 && !page_full; pair = iter.next()) {
                auto [run, is_null] = pair;
                size_t num_add = run;
                if (!is_null) {
                    num_add = _page_builder->add(ptr, run);
                    _null_map_builder_v1->add_run(false, num_add);
                } else {
                    _null_map_builder_v1->add_run(true, run);
                    has_null_in_page = true;
                }
                page_full = num_add < run;
                num_written += num_add;
                ptr += field_size * num_add;
            }
        }

        if (_has_index_builder & has_null_in_page) {
            const uint8_t* pdata = data;
            ByteIterator iter(null_flags, num_written);
            for (auto pair = iter.next(); pair.first > 0; pair = iter.next()) {
                auto [run, is_null] = pair;
                if (is_null) {
                    INDEX_ADD_NULLS(_zone_map_index_builder, run);
                    INDEX_ADD_NULLS(_bitmap_index_builder, run);
                    INDEX_ADD_NULLS(_bloom_filter_index_builder, run);
#ifndef __APPLE__
                    INDEX_ADD_NULLS(_inverted_index_builder, run);
#endif
                } else {
                    INDEX_ADD_VALUES(_zone_map_index_builder, pdata, run);
                    INDEX_ADD_VALUES(_bitmap_index_builder, pdata, run);
                    INDEX_ADD_VALUES(_bloom_filter_index_builder, pdata, run);
#ifndef __APPLE__
                    INDEX_ADD_VALUES(_inverted_index_builder, pdata, run);
#endif
                }
                pdata += type_info()->size() * run;
            }
        } else {
            INDEX_ADD_VALUES(_zone_map_index_builder, data, num_written);
            INDEX_ADD_VALUES(_bitmap_index_builder, data, num_written);
            INDEX_ADD_VALUES(_bloom_filter_index_builder, data, num_written);
#ifndef __APPLE__
            INDEX_ADD_VALUES(_inverted_index_builder, data, num_written);
#endif
        }

        _next_rowid += num_written;
        data += field_size * num_written;
        null_flags += num_written;
        if (page_full) {
            RETURN_IF_ERROR(finish_current_page());
        }
        remaining -= num_written;
    }
    return Status::OK();
}

////////////////////////////////////////////////////////////////////////////////

StringColumnWriter::StringColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info,
                                       std::unique_ptr<ScalarColumnWriter> column_writer)
        : ColumnWriter(std::move(type_info), opts.meta->length(), opts.meta->is_nullable()),
          _scalar_column_writer(std::move(column_writer)) {}

Status StringColumnWriter::append(const Column& column) {
    if (config::enable_check_string_lengths) {
        RETURN_IF_ERROR(check_string_lengths(column));
    }
    if (_is_speculated) {
        return _scalar_column_writer->append(column);
    }

    if (_buf_column == nullptr) {
        // First column size is greater than speculate size or byte size large than UINT32_MAX.
        // Because if columns' byte size than UINT32_MAX, that will cause BinaryColumn<uint32_t> overflow
        if (column.size() >= config::dictionary_speculate_min_chunk_size || column.byte_size() >= UINT32_MAX) {
            _is_speculated = true;
            speculate_column_and_set_encoding(column);
            return _scalar_column_writer->append(column);
        } else {
            _buf_column = column.clone_empty();
            _buf_column->append(column, 0, column.size());
            return Status::OK();
        }
    }
    if (column.size() + _buf_column->size() >= config::dictionary_speculate_min_chunk_size ||
        column.byte_size() + _buf_column->byte_size() >= UINT32_MAX) {
        // If it is predicted that _buf_column will exceed the limit after append column,
        // skip append column
        _is_speculated = true;
        speculate_column_and_set_encoding(*_buf_column);
        RETURN_IF_ERROR(_scalar_column_writer->append(*_buf_column));
        _buf_column.reset();
        RETURN_IF_ERROR(_scalar_column_writer->append(column));
    } else {
        _buf_column->append(column, 0, column.size());
    }
    return Status::OK();
}

inline void StringColumnWriter::speculate_column_and_set_encoding(const Column& column) {
    Status st;
    size_t dict_bytes = 0;
    if (column.is_nullable()) {
        const auto& data_col = down_cast<const NullableColumn&>(column).data_column();
        const auto& bin_col = down_cast<const BinaryColumn&>(*data_col);
        const auto detect_encoding = speculate_string_encoding(bin_col, &dict_bytes);
        st = _scalar_column_writer->set_encoding(detect_encoding);
    } else if (column.is_binary()) {
        const auto& bin_col = down_cast<const BinaryColumn&>(column);
        auto detect_encoding = speculate_string_encoding(bin_col, &dict_bytes);
        st = _scalar_column_writer->set_encoding(detect_encoding);
    }
    CHECK(st.ok()) << st;
    // The values the speculation went through are the first the column writer adds (all of them when the segment has
    // fewer rows than a speculation takes), so their dictionary is reserved once instead of grown value by value.
    if (dict_bytes > 0) {
        _scalar_column_writer->reserve_dictionary(dict_bytes);
    }
}

inline EncodingTypePB StringColumnWriter::speculate_string_encoding(const BinaryColumn& bin_col, size_t* dict_bytes) {
    *dict_bytes = 0;
    auto row_count = bin_col.size();
    auto ratio = config::dictionary_encoding_ratio;
    auto max_card = static_cast<size_t>(static_cast<double>(row_count) * ratio);

    // When the column is too high-cardinality for dictionary encoding, fall back to plain.
    // If delta-offset plain is enabled, use the delta-offset variant so the offset trailer
    // (which dominates the compressed size of high-cardinality string columns) compresses
    // far better. The choice is recorded in the column meta encoding.
    const EncodingTypePB plain_encoding =
            config::enable_binary_plain_delta_offset ? PLAIN_ENCODING_DELTA_OFFSET : PLAIN_ENCODING;

    if (row_count > dictionary_min_rowcount) {
        phmap::flat_hash_set<size_t> hash_set;
        // The size estimate of a dictionary page of the distinct values: their bytes, one offset each and the count.
        size_t distinct_bytes = sizeof(uint32_t);
        for (size_t i = 0; i < row_count; i++) {
            Slice value = bin_col.get_slice(i);
            if (hash_set.insert(SliceHash()(value)).second) {
                distinct_bytes += value.size + sizeof(uint32_t);
            }
            if (hash_set.size() > max_card) {
                return plain_encoding;
            }
        }
        *dict_bytes = distinct_bytes;
    }

    return DICT_ENCODING;
}

Status StringColumnWriter::finish() {
    if (_is_speculated) {
        return _scalar_column_writer->finish();
    }

    _is_speculated = true;
    if (_buf_column != nullptr) {
        speculate_column_and_set_encoding(*_buf_column);
        Status st = _scalar_column_writer->append(*_buf_column);
        _buf_column.reset();
        if (!st.ok()) {
            return st;
        }
    } else {
        // No append ever ran, so the deferred speculate-and-set-encoding in
        // append() never ran either and the inner ScalarColumnWriter still has
        // _encoding_info == nullptr. ScalarColumnWriter::finish() dereferences
        // _encoding_info unconditionally, so install a default encoding here
        // before forwarding. DEFAULT_ENCODING resolves to the type's default
        // inside EncodingInfo::get().
        RETURN_IF_ERROR(_scalar_column_writer->set_encoding(DEFAULT_ENCODING));
    }

    return _scalar_column_writer->finish();
}

Status StringColumnWriter::check_string_lengths(const Column& column) {
    size_t limit = length();
    auto row_count = column.size();
    const uint8_t* null =
            is_nullable() ? down_cast<const NullableColumn*>(&column)->immutable_null_column_data().data() : nullptr;
    const BinaryColumn* bin_col;

    if (is_nullable()) {
        const auto& data_col = down_cast<const NullableColumn*>(&column)->data_column();
        bin_col = down_cast<const BinaryColumn*>(data_col.get());
    } else {
        bin_col = down_cast<const BinaryColumn*>(&column);
    }
    for (size_t i = 0; i < row_count; i++) {
        // skip string length check if it is null
        if (null != nullptr && null[i] == DATUM_NULL) {
            continue;
        }
        Slice slice = bin_col->get_slice(i);
        if (slice.get_size() > limit) {
            return Status::InvalidArgument(fmt::format("string length({}) > limit({}), string: {}", slice.get_size(),
                                                       limit, slice.to_string()));
        }
    }
    return Status::OK();
}

DictColumnWriter::DictColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info,
                                   std::unique_ptr<ScalarColumnWriter> column_writer)
        : ColumnWriter(std::move(type_info), opts.meta->length(), opts.meta->is_nullable()),
          _scalar_column_writer(std::move(column_writer)) {}

Status DictColumnWriter::append(const Column& column) {
    if (_is_speculated) {
        return _scalar_column_writer->append(column);
    }

    if (_buf_column == nullptr) {
        // First column size is greater than speculate size or byte size large than UINT32_MAX.
        // Because if columns' byte size than UINT32_MAX, that will cause BinaryColumn<uint32_t> overflow
        if (column.size() >= config::dictionary_speculate_min_chunk_size || column.byte_size() >= UINT32_MAX) {
            _is_speculated = true;
            RETURN_IF_ERROR(speculate_column_and_set_encoding(column));
            return _scalar_column_writer->append(column);
        } else {
            _buf_column = column.clone_empty();
            _buf_column->append(column, 0, column.size());
            return Status::OK();
        }
    }
    if (column.size() + _buf_column->size() >= config::dictionary_speculate_min_chunk_size ||
        column.byte_size() + _buf_column->byte_size() >= UINT32_MAX) {
        // If it is predicted that _buf_column will exceed the limit after append column,
        // skip append column
        _is_speculated = true;
        RETURN_IF_ERROR(speculate_column_and_set_encoding(*_buf_column));
        RETURN_IF_ERROR(_scalar_column_writer->append(*_buf_column));
        _buf_column.reset();
        RETURN_IF_ERROR(_scalar_column_writer->append(column));
    } else {
        _buf_column->append(column, 0, column.size());
    }
    return Status::OK();
}

inline Status DictColumnWriter::speculate_column_and_set_encoding(const Column& column) {
    Status st;
    EncodingTypePB detect_encoding;
    LogicalType logicalType = delegate_type(type_info()->type());
    switch (logicalType) {
    case TYPE_SMALLINT:
        detect_encoding = speculate_encoding<TYPE_SMALLINT>(column);
        break;
    case TYPE_INT:
        detect_encoding = speculate_encoding<TYPE_INT>(column);
        break;
    case TYPE_BIGINT:
        detect_encoding = speculate_encoding<TYPE_BIGINT>(column);
        break;
    case TYPE_LARGEINT:
        detect_encoding = speculate_encoding<TYPE_LARGEINT>(column);
        break;
    case TYPE_FLOAT:
        detect_encoding = speculate_encoding<TYPE_FLOAT>(column);
        break;
    case TYPE_DOUBLE:
        detect_encoding = speculate_encoding<TYPE_DOUBLE>(column);
        break;
    case TYPE_DATE:
        detect_encoding = speculate_encoding<TYPE_DATE>(column);
        break;
    case TYPE_DATETIME:
        detect_encoding = speculate_encoding<TYPE_DATETIME>(column);
        break;
    case TYPE_DECIMALV2:
        detect_encoding = speculate_encoding<TYPE_DECIMALV2>(column);
        break;
    default:
        return Status::InternalError(strings::Substitute("$0 type should not use dictionary encoding", logicalType));
    }
    st = _scalar_column_writer->set_encoding(detect_encoding);
    CHECK(st.ok()) << st;
    return st;
}

// The detection logic here uses a set to record the distinct values of a sample column. When the number
// of distinct values exceeds row_count * ratio, dictionary encoding is no longer used.
// Here, row_count is the number of elements in the sample column, and ratio is set by the user.
template <LogicalType Type>
inline EncodingTypePB DictColumnWriter::speculate_encoding(const Column& column) {
    using ColumnType = typename RunTimeTypeTraits<Type>::ColumnType;
    const ColumnType* numerical_col;
    if (column.is_nullable()) {
        const auto& data_col = down_cast<const NullableColumn&>(column).data_column();
        numerical_col = &down_cast<const ColumnType&>(*data_col);
    } else {
        numerical_col = &down_cast<const ColumnType&>(column);
    }

    auto row_count = numerical_col->size();
    auto ratio = config::dictionary_encoding_ratio_for_non_string_column;
    auto max_card = static_cast<size_t>(static_cast<double>(row_count) * ratio);

    if (row_count > dictionary_min_rowcount) {
        using CppType = typename RunTimeTypeTraits<Type>::CppType;
        // Count distinct values the way DictPageBuilder keys its dictionary, so the count matches the number of
        // entries the dictionary will take (for FLOAT and DOUBLE, +0.0 and -0.0 are two values and the copies of
        // one NaN are one).
        phmap::flat_hash_set<CppType, typename DictKeyTraits<CppType>::Hash, typename DictKeyTraits<CppType>::Eq>
                hash_set;
        for (size_t i = 0; i < row_count; i++) {
            CppType value = numerical_col->immutable_data()[i];
            hash_set.insert(value);
            if (hash_set.size() > max_card) {
                return BIT_SHUFFLE;
            }
        }
    }

    return DICT_ENCODING;
}

Status DictColumnWriter::finish() {
    if (_is_speculated) {
        return _scalar_column_writer->finish();
    }

    _is_speculated = true;
    if (_buf_column != nullptr) {
        RETURN_IF_ERROR(speculate_column_and_set_encoding(*_buf_column));
        Status st = _scalar_column_writer->append(*_buf_column);
        _buf_column.reset();
        if (!st.ok()) {
            return st;
        }
    } else {
        // Same deferred-encoding hazard as StringColumnWriter::finish(): with
        // zero appends the inner ScalarColumnWriter has _encoding_info ==
        // nullptr, and its finish() would deref it.
        RETURN_IF_ERROR(_scalar_column_writer->set_encoding(DEFAULT_ENCODING));
    }

    return _scalar_column_writer->finish();
}

} // namespace starrocks
