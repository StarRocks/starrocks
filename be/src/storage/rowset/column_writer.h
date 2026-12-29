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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/column_writer.h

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

#include <memory> // for unique_ptr

#include "column/global_dict/types.h"
#include "column/global_dict/types_fwd_decl.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"      // for Status
#include "gen_cpp/segment.pb.h" // for EncodingTypePB
#include "gutil/strings/substitute.h"
#include "storage_primitive/flat_json_config.h"
#ifndef __APPLE__
#include "storage/index/inverted/inverted_writer.h"
#endif
#include "base/bit/bitmap.h"   // for BitmapChange
#include "base/string/slice.h" // for OwnedSlice
#include "storage/rowset/binary_dict_page.h"
#include "storage/rowset/ordinal_page_index.h" // DeferredOrdinalIndex, OrdinalIndexWriter
#include "storage/rowset/page_pointer.h"       // for PagePointer
#include "storage/tablet_schema.h"             // for TabletColumn
#include "storage_primitive/rowid_types.h"

namespace starrocks {

class TypeInfo;
class BlockCompressionCodec;
class WritableFile;

namespace compression {
class ZstdCDict;
} // namespace compression

class Column;

static const size_t dictionary_min_rowcount = 256;

struct ColumnWriterOptions {
    ColumnWriterOptions();

    // input and output parameter:
    // - input: column_id/unique_id/type/length/encoding/compression/is_nullable members
    // - output: encoding/indexes/dict_page members
    ColumnMetaPB* meta;
    uint32_t data_page_size;
    uint32_t page_format = 2;
    // store compressed page only when space saving is above the threshold.
    // space saving = 1 - compressed_size / uncompressed_size
    double compression_min_space_saving = 0.1;
    bool need_zone_map = false;
    bool zone_map_truncate_string = false; // truncate string at write time to reduce comparison/metadata overhead.
    bool need_bitmap_index = false;
    bool need_bloom_filter = false;
    bool need_vector_index = false;
    bool need_inverted_index = false;

    std::unordered_map<IndexType, std::string> standalone_index_file_paths;
    std::unordered_map<IndexType, TabletIndex> tablet_index;

    // for char/varchar will speculate encoding in append
    // for others will decide encoding in init method
    bool need_speculate_encoding = false;

    // when column data is encoding by dict
    // if global_dict is not nullptr, will checkout whether global_dict can cover all data
    const GlobalDictMap* global_dict = nullptr;
    // map<sub_column_name, dict> for FlatJSON
    std::unordered_map<std::string, const GlobalDictMap> flat_json_dicts;

    bool is_compaction = false;
    bool need_flat = false;
    // JSON columns the segment writer writes together; a flat JSON compaction splits its buffer budget among them.
    size_t json_columns_in_segment = 1;

    std::string field_name;
    const FlatJsonConfig* flat_json_config = nullptr;
    // For a nullable fixed-length column: write zeros into the value slots of NULL rows wherever they hold anything
    // else. Page format v2 stores the value slot of every row, and NullableColumn::append_nulls() leaves those slots
    // uninitialized, so they carry leftover bytes that compress poorly. Set for flat JSON sub-columns from the table
    // property flat_json.zero.null.slots.
    bool zero_null_slots = false;

    // compression dict column-level compression dictionary (a ZSTD dictionary). Set true (via segment_writer from
    // the tablet schema, or propagated to flat-JSON sub-columns) to build a
    // per-column per-segment sampled dictionary and compress every data page
    // referencing it. Only meaningful for ZSTD PLAIN string/JSON columns.
    bool use_zstd_compression = false;
    // How much smaller the trial pages have to get before the per-column dictionary
    // is kept. Defaults to config::zstd_compression_dict_min_gain; tests set it
    // directly, including to a negative value, to force a decision either way.
    double zstd_compression_dict_min_gain = 0.10;
    // Initialized from config::zstd_compression_dict_sample_bytes in the constructor
    // (config.h is deliberately not included by this header).
    uint32_t zstd_compression_dict_sample_bytes;

    std::string to_string() const {
        std::string meta_str;
        if (meta) {
            meta_str = meta->DebugString();
            std::replace(meta_str.begin(), meta_str.end(), '\n', ',');
        } else {
            meta_str = "null";
        }
        std::ostringstream oss;
        oss << "ColumnWriterOptions{";
        oss << "meta=" << meta_str << ", ";
        oss << "data_page_size=" << data_page_size << ", ";
        oss << "page_format=" << page_format << ", ";
        oss << "compression_min_space_saving=" << compression_min_space_saving << ", ";
        oss << "need_zone_map=" << need_zone_map << ", ";
        oss << "need_bitmap_index=" << need_bitmap_index << ", ";
        oss << "need_bloom_filter=" << need_bloom_filter << ", ";
        oss << "need_vector_index=" << need_vector_index << ", ";
        oss << "need_inverted_index=" << need_inverted_index << ", ";
        // oss << "standalone_index_file_paths.size=" << standalone_index_file_paths.size() << ", ";
        // oss << "tablet_index.size=" << tablet_index.size() << ", ";
        oss << "need_speculate_encoding=" << need_speculate_encoding << ", ";
        // oss << "global_dict=" << (global_dict ? "set" : "null") << ", ";
        oss << "is_compaction=" << is_compaction << ", ";
        oss << "need_flat=" << need_flat << ", ";
        oss << "field_name=\"" << field_name << "\", ";
        oss << "zero_null_slots=" << zero_null_slots << ", ";
        oss << "use_zstd_compression=" << use_zstd_compression << ", ";
        oss << "zstd_compression_dict_min_gain=" << zstd_compression_dict_min_gain << ", ";
        oss << "flat_json_config=" << (flat_json_config ? flat_json_config->to_string() : "null");
        oss << "}";
        return oss.str();
    }
};

class BitmapIndexWriter;
class EncodingInfo;
class NullMapRLEBuilder;
class NullFlagsBuilder;
class OrdinalIndexWriter;
class PageBuilder;
class BloomFilterIndexWriter;
class ZoneMapIndexWriter;

class ColumnWriter {
public:
    static StatusOr<std::unique_ptr<ColumnWriter>> create(const ColumnWriterOptions& opts, const TabletColumn* column,
                                                          WritableFile* wfile);

    explicit ColumnWriter(TypeInfoPtr type_info, int length, bool is_nullable)
            : _type_info(std::move(type_info)), _length(length), _is_nullable(is_nullable) {}

    virtual ~ColumnWriter() = default;

    virtual Status init() = 0;

    virtual Status append(const Column& column) = 0;

    virtual Status finish_current_page() = 0;

    virtual uint64_t estimate_buffer_size() = 0;

    // finish append data
    virtual Status finish() = 0;

    // write all data into file
    virtual Status write_data() = 0;

    virtual Status write_ordinal_index() = 0;

    virtual Status write_zone_map() = 0;

    virtual Status write_bitmap_index() = 0;

    virtual Status write_bloom_filter_index() = 0;

    virtual Status write_inverted_index() { return Status::OK(); }

    // Hand the ordinal-index builder(s) of this column to the caller, so that the writer itself can
    // be destroyed on schedule while the index is written later, next to the footer
    // (config::lake_enable_segment_tail_index_region). A composite writer contributes one per leaf, in
    // the same order write_ordinal_index() would have written them.
    //
    // Taking only what has to survive, rather than keeping the whole writer and freeing the rest,
    // is deliberate: every other builder is already flushed by this point and holds memory that
    // finish() does not return -- BitmapIndexWriterImpl::finish() empties its map but keeps its
    // MemPool -- and a vertical writer would otherwise carry one per indexed column of every
    // column group until the footer. This way that memory goes back exactly when it always did,
    // and a builder added here later cannot be retained by accident.
    virtual void take_ordinal_index_builders(std::vector<DeferredOrdinalIndex>* out) {}

    virtual Status write_vector_index(uint64_t* index_size) { return Status::OK(); }

    virtual ordinal_t get_next_rowid() const = 0;

    // only invalid in the case of global_dict is not nullptr
    // column is not encoding by dict or append new words that
    // not in global_dict, it will return false
    // return false if type is not string column
    virtual bool is_global_dict_valid() { return false; }

    TypeInfo* type_info() const { return _type_info.get(); }
    int length() const { return _length; }
    bool is_nullable() const { return _is_nullable; }

    virtual uint64_t total_mem_footprint() const = 0;

protected:
    TypeInfoPtr _type_info;
    // NOTE: only used for CHAR/VARCHAR type.
    int _length;
    bool _is_nullable;
};

// Encode one column's data into some memory slice.
// Because some columns would be stored in a file, we should wait
// until all columns has been finished, and then data can be written
// to file
class ScalarColumnWriter final : public ColumnWriter {
public:
    ScalarColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info, WritableFile* output_file);

    ~ScalarColumnWriter() override;

    Status init() override;

    Status append(const Column& column) override;
    Status append(const Column&, const Buffer<Slice>& data);

    // When a NULL row among |count| values of |field_size| bytes holds anything but zero, writes to |dst| a copy of
    // the values with those of the NULL rows set to zero and returns true. Otherwise returns false and leaves |dst|
    // alone. Public for tests, which call it with every value width.
    static bool zero_null_slots_of_block(const uint8_t* src, const uint8_t* null_flags, size_t count, size_t field_size,
                                         uint8_t* dst);

    // Write offset column, it's only used in ArrayColumn
    Status append_array_offsets(const Column& column);

    // rebuild char/varchar encoding when _page_builder is empty
    Status set_encoding(const EncodingTypePB& encoding);

    // Reserve the dictionary page for |bytes|, the size estimate of the dictionary of the values about to be added.
    void reserve_dictionary(size_t bytes);

    Status finish_current_page() override;

    uint64_t estimate_buffer_size() override;

    // finish append data
    Status finish() override;

    Status write_data() override;
    Status write_ordinal_index() override;
    Status write_zone_map() override;
    Status write_bitmap_index() override;

    // Defined out of line: OrdinalIndexWriter is only forward declared in this header, and moving
    // a unique_ptr of it needs a complete type.
    void take_ordinal_index_builders(std::vector<DeferredOrdinalIndex>* out) override;
    Status write_bloom_filter_index() override;
    Status write_inverted_index() override;

    ordinal_t get_next_rowid() const override { return _next_rowid; }

    bool is_global_dict_valid() override { return _is_global_dict_valid; }

    uint64_t total_mem_footprint() const override { return _total_mem_footprint; }

private:
    // All Pages will be organized into a linked list
    struct Page {
        // the data vector may contain:
        //     1. one OwnedSlice if the page body is compressed
        //     2. one OwnedSlice if the page body is not compressed and doesn't have nullmap
        //     3. two OwnedSlice if the page body is not compressed and has nullmap
        // use vector for easier management for lifetime of OwnedSlice
        std::vector<OwnedSlice> data;
        PageFooterPB footer;
        Page* next = nullptr;
    };

    struct PageHead {
        Page* head = nullptr;
        Page* tail = nullptr;
    };

    void _push_back_page(Page* page) {
        // add page to pages' tail
        if (_pages.tail != nullptr) {
            _pages.tail->next = page;
        }
        _pages.tail = page;
        if (_pages.head == nullptr) {
            _pages.head = page;
        }
        for (auto& data_slice : page->data) {
            _data_size += data_slice.slice().size;
        }
        // estimate (page footer + footer size + checksum) took 20 bytes
        _data_size += 20;
    }

    Status _append(const uint8_t* data, const uint8_t* null_flags, size_t count, bool has_null);

    // Hands |count| values to the page builder a block at a time, with the value slots of NULL rows set to zero in the
    // blocks where they hold anything else, and returns how many the page took.
    size_t _add_values_zeroing_null_slots(const uint8_t* data, const uint8_t* null_flags, size_t count,
                                          size_t field_size);

    Status _write_data_page(Page* page);

    ColumnWriterOptions _opts;
    WritableFile* _wfile;
    uint32_t _curr_page_format;
    // total size of data page list
    uint64_t _data_size{0};

    // cached generated pages,
    PageHead _pages;
    ordinal_t _first_rowid = 0;
    ordinal_t _next_rowid = 0;

    const BlockCompressionCodec* _compress_codec = nullptr;
    const EncodingInfo* _encoding_info = nullptr;

    std::unique_ptr<PageBuilder> _page_builder;

    // Used when _opts.page_format == 1, using Run-Length encoding to build the null map.
    std::unique_ptr<NullMapRLEBuilder> _null_map_builder_v1;

    // Used when _opts.page_format == 2, using bitshuffle encoding to build the null map.
    // Used when _opts.page_format == 3, using lz4 encoding to build the null map.
    std::unique_ptr<NullFlagsBuilder> _null_map_builder_v2;

    std::unique_ptr<OrdinalIndexWriter> _ordinal_index_builder;
    std::unique_ptr<ZoneMapIndexWriter> _zone_map_index_builder;
    std::unique_ptr<BitmapIndexWriter> _bitmap_index_builder;
    std::unique_ptr<BloomFilterIndexWriter> _bloom_filter_index_builder;
#ifndef __APPLE__
    std::unique_ptr<InvertedWriter> _inverted_index_builder;
#endif

    // _zone_map_index_builder != NULL || _bitmap_index_builder != NULL || _bloom_filter_index_builder != NULL
    bool _has_index_builder = false;
    int64_t _element_ordinal = 0;
    int64_t _previous_ordinal = 0;

    bool _is_global_dict_valid = true;

    uint64_t _total_mem_footprint = 0;

    // Write side of the per-column ZSTD compression dictionary. Lazily built from
    // the first eligible page's encoded values; every page AFTER that one is then
    // compressed referencing it. See finish_current_page() (sampling gate) and
    // write_data() (dict page emission).
    //
    // The page the sample came from is compressed WITHOUT the dictionary. It would
    // otherwise compress against itself, which tells us nothing about whether the
    // dictionary is worth keeping -- and the reader decodes a no-dict frame
    // identically whether or not a raw-content dictionary is referenced, so a plain
    // page 0 in a dictionary column is safe.
    std::unique_ptr<compression::ZstdCDict> _compression_cdict;
    std::string _zstd_compression_dict_sample; // dict bytes, persisted as the dict page
    bool _zstd_compression_dict_ready = false; // _compression_cdict has been built
    bool _cdict_used = false;                  // at least one data page was actually dict-compressed
    // Whether the dictionary has been put to the test yet. The first page compressed
    // after the dictionary exists is compressed BOTH ways and the smaller result is
    // kept; if the dictionary did not win by a clear margin it is abandoned for the
    // whole column, which is what keeps it from costing anything on data it cannot
    // help (incompressible bytes, rows so large a page holds one of them, columns
    // whose redundancy a plain page already captures).
    bool _zstd_compression_dict_proven = false;
    // Trial state. The first kZstdDictTrialPages pages after the sample are
    // compressed BOTH ways and written plainly, so the decision stays reversible
    // without buffering anything. Several pages rather than one, because a column
    // whose rows differ wildly in size can easily open with pages the dictionary
    // cannot help and still benefit greatly overall.
    static constexpr int kZstdDictTrialPages = 8;
    int _zstd_compression_dict_trial_pages = 0;
    uint64_t _zstd_compression_dict_trial_with = 0;
    uint64_t _zstd_compression_dict_trial_without = 0;
    // A column that never reaches kZstdDictTrialPages pages ends up with no
    // dictionary at all, which is the right answer for it: the dictionary page is
    // about a page in size, so on a column of a few pages it cannot pay for itself
    // however well it compresses them.
    // Set when the trial rejected the dictionary. The decision is final for the
    // whole column: without it the sampling gate below, which only asks whether a
    // dictionary exists right now, would simply build another one from a later page
    // and that one would never be put to the test.
    bool _zstd_compression_dict_abandoned = false;
    // Set for exactly the page the dictionary was sampled from, so that page is
    // compressed plainly instead of against itself.
    bool _sampling_page = false;
    // Level to bake into the CDict (-1 = zstd default).
    int _effective_compression_level() const;

    Buffer<Slice> _slice_buf;

    // ColumnWriterOptions::zero_null_slots on a nullable column of a fixed-length type, whose v2 pages encode the
    // value slots of NULL rows.
    bool _zero_null_slots = false;
};

} // namespace starrocks
