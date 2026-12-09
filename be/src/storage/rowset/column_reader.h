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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "base/concurrency/once.h"
#include "cache/mem_cache/page_handle.h"
#include "common/statusor.h"
#include "gen_cpp/segment.pb.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/bloom_filter_index_reader.h"
#include "storage/rowset/options.h"
#include "storage/rowset/ordinal_page_index.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/zone_map_index.h"
#include "storage_primitive/predicate_tree/predicate_tree_fwd.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"
#include "types/datum.h"

namespace starrocks {

class BlockCompressionCodec;
class MemTracker;

namespace compression {
class ZstdDDict;
} // namespace compression

class ColumnPredicate;
class Column;
class ZoneMapDetail;
struct GeoTypeDescriptor;

class BloomFilter;
class BitmapIndexIterator;
class BitmapIndexReader;
class ColumnIterator;
struct ColumnIteratorOptions;
class EncodingInfo;
class PageDecoder;
class PagePointer;
class ParsedPage;
class ZoneMapIndexPB;
class ZoneMapPB;
class Segment;
struct NgramBloomFilterReaderOptions;

// There will be concurrent users to read the same column. So
// we should do our best to reduce resource usage through share
// same information, such as OrdinalPageIndex and Page data.
// This will cache data shared by all reader
class ColumnReader {
    struct private_type;
    struct SubReaderId;

public:
    // Create and initialize a ColumnReader.
    // This method will not take the ownership of |meta|.
    // Note that |meta| is mutable, this method may change its internal state.
    //
    // The primary purpose of the |column| currently is to obtain the name and unique ID of the sub_column
    // to support the add/drop field functionality of the struct column.
    // It is important that the |column| needs to be consistent with the tablet schema corresponding to the segment.
    // If you can ensure that this column does not involve a struct column, the |column| can be set to nullptr.
    //
    // To developers: keep this method lightweight, should not incur any I/O.
    static StatusOr<std::unique_ptr<ColumnReader>> create(ColumnMetaPB* meta, Segment* segment,
                                                          const TabletColumn* column);

    ColumnReader(const private_type&, Segment* segment);
    ~ColumnReader();

    ColumnReader(const ColumnReader&) = delete;
    void operator=(const ColumnReader&) = delete;
    ColumnReader(ColumnReader&&) = delete;
    void operator=(ColumnReader&&) = delete;

    // create a new column iterator.
    StatusOr<std::unique_ptr<ColumnIterator>> new_iterator(ColumnAccessPath* path = nullptr,
                                                           const TabletColumn* column = nullptr);

    // Caller should free returned iterator after unused.
    // TODO: StatusOr<std::unique_ptr<ColumnIterator>> new_bitmap_index_iterator()
    Status new_bitmap_index_iterator(const IndexReadOptions& opts, BitmapIndexIterator** iterator);

    // Seek to the first entry in the column.
    Status seek_to_first(OrdinalPageIndexIterator* iter);
    Status seek_at_or_before(ordinal_t ordinal, OrdinalPageIndexIterator* iter);
    Status seek_by_page_index(int page_index, OrdinalPageIndexIterator* iter);

    // read a page from file into a page handle
    Status read_page(const ColumnIteratorOptions& iter_opts, const PagePointer& pp, PageHandle* handle,
                     Slice* page_body, PageFooterPB* footer);

    bool is_nullable() const { return _flags & kIsNullableMask; }

    const EncodingInfo* encoding_info() const { return _encoding_info; }

    bool has_zone_map() const { return _zonemap_index != nullptr; }
    bool has_bitmap_index() const { return _bitmap_index != nullptr; }
    bool has_bloom_filter_index() const { return _bloom_filter_index != nullptr; }
    // If the column's bloom-filter index was tombstoned via a lake
    // metadata-only DROP, the footer bloom is stale and must not be
    // interpreted as either "original" or "ngram" bloom until compaction
    // rewrites the segment. dropped_table_indices on the tablet schema
    // carries that signal. Both flavors share the same footer storage
    // (_bloom_filter_index), so either tombstone disqualifies the footer.
    bool _bloom_filter_index_dropped() const {
        return _segment->tablet_schema().has_dropped_index(_column_unique_id, NGRAMBF) ||
               _segment->tablet_schema().has_dropped_index(_column_unique_id, BLOOM_FILTER);
    }
    bool has_original_bloom_filter_index() const {
        return _bloom_filter_index != nullptr && !_bloom_filter_index_dropped() &&
               (!_segment->tablet_schema().has_index(_column_unique_id, NGRAMBF));
    }
    bool has_ngram_bloom_filter_index() const {
        return _bloom_filter_index != nullptr && !_bloom_filter_index_dropped() &&
               _segment->tablet_schema().has_index(_column_unique_id, NGRAMBF);
    }

    ZoneMapPB* segment_zone_map() const { return _segment_zone_map.get(); }

    // Where the root pages of this column's indexes are, copied from the footer when the reader is created. Unlike
    // the index metas, which loading an index releases, these stay valid for the reader's lifetime, so a reader may
    // look at them while another thread loads the index. A root that is not the sole data page of its index sits
    // right after that index's other pages. A size of 0 means the column has no such index.
    struct IndexRootPages {
        PagePointer ordinal;
        bool ordinal_root_is_data = true;
        PagePointer zone_map;
        bool zone_map_root_is_data = true;
        PagePointer bloom_filter;
        bool bloom_filter_root_is_data = true;
        // The bitmap index loads the root of its dictionary's value index, of its dictionary's ordinal index when it
        // has one, and of its bitmaps' ordinal index. The dictionary and the bitmaps are IndexedColumns, whose index
        // has a single level: each root is the only index page of its index, or the only data page of its column.
        // The load does not read a root that is a data page: the lookups do.
        PagePointer bitmap_dict_value;
        bool bitmap_dict_value_root_is_data = true;
        PagePointer bitmap_dict_ordinal;
        bool bitmap_dict_ordinal_root_is_data = true;
        PagePointer bitmap_ordinal;
        bool bitmap_ordinal_root_is_data = true;
        // The builtin inverted index (GIN) is a bitmap index over the tokens: its load reads the same three roots.
        PagePointer gin_dict_value;
        bool gin_dict_value_root_is_data = true;
        PagePointer gin_dict_ordinal;
        bool gin_dict_ordinal_root_is_data = true;
        PagePointer gin_bitmap_ordinal;
        bool gin_bitmap_ordinal_root_is_data = true;
        // The same roots of its ngram dictionary and of the ngram bitmaps, which only a wildcard query loads.
        PagePointer gin_ngram_dict_value;
        bool gin_ngram_dict_value_root_is_data = true;
        PagePointer gin_ngram_dict_ordinal;
        bool gin_ngram_dict_ordinal_root_is_data = true;
        PagePointer gin_ngram_bitmap_ordinal;
        bool gin_ngram_bitmap_ordinal_root_is_data = true;
    };
    const IndexRootPages& index_root_pages() const { return _index_root_pages; }
    // Sets the bitmap index roots of |roots| from |meta|, which may also come from an IDG .idx file. The page
    // pointers are relative to the file that holds the index.
    static void set_bitmap_index_root_pages(const BitmapIndexPB& meta, IndexRootPages* roots);

    // Observe only successfully published index loads. These readers are immutable after load;
    // do not inspect the index metas, which the loading thread may already have released.
    bool has_loaded_ordinal_index() const;
    bool has_loaded_zone_map_index() const;
    bool has_loaded_bitmap_index() const;
    bool has_loaded_inverted_index() const { return _inverted_index_loaded(); }
    // Whether the ngram index of the builtin inverted index has been loaded, which only a wildcard query does.
    bool has_loaded_gin_ngram_index() const { return _gin_ngram_loaded.load(std::memory_order_acquire); }

    PagePointer get_dict_page_pointer() const { return _dict_page_pointer; }
    LogicalType column_type() const { return _column_type; }
    const GeoTypeDescriptor* geo_descriptor() const { return _geo_descriptor.get(); }
    int32_t column_length() const { return _column_length; }
    bool has_all_dict_encoded() const { return _flags & kHasAllDictEncodedMask; }
    bool all_dict_encoded() const { return _flags & kAllDictEncodedMask; }

    uint64_t total_mem_footprint() const { return _total_mem_footprint; }

    int32_t num_data_pages() const { return _ordinal_index ? _ordinal_index->num_data_pages() : 0; }
    // Return the total size of all data pages
    int64_t data_page_footprint() const;

    // The bytes of the file a read of every row of this column goes through: the data pages and the dictionary
    // pages of the column and of each of its sub columns, including those a read may skip, such as the fields
    // dropped from a STRUCT. The indexes a read only consults (zone map, bloom filter, ...) are not counted. Reads
    // nothing, so it is unknown (nullopt) while a column of the tree has more than one data page and the ordinal
    // index that lists them is not loaded.
    std::optional<int64_t> read_footprint() const;

    // Return the ordinal range of a page
    std::pair<ordinal_t, ordinal_t> get_page_range(size_t page_index);

    // page-level zone map filter.
    Status zone_map_filter(const std::vector<const ::starrocks::ColumnPredicate*>& p,
                           const ::starrocks::ColumnPredicate* del_predicate,
                           std::unordered_set<uint32_t>* del_partial_filtered_pages, SparseRange<>* row_ranges,
                           const IndexReadOptions& opts, CompoundNodeType pred_relation,
                           const Range<>* src_range = nullptr);

    // NOTE: RAW interface should be used carefully
    // Return all page-level zonemap
    StatusOr<std::vector<ZoneMapDetail>> get_raw_zone_map(const IndexReadOptions& opts);

    // segment-level zone map filter.
    // Return false to filter out this segment.
    // same as `match_condition`, used by vector engine.
    bool segment_zone_map_filter(const std::vector<const ::starrocks::ColumnPredicate*>& predicates) const;

    /// Treat the relationship between |predicates| as `(s_pred_1 OR s_pred_2 OR ... OR s_pred_n) AND (ns_pred_1 AND ns_pred_2 AND ... AND ns_pred_n)`,
    /// where s_pred_i denotes a predicate which supports bloom filter, and ns_pred_i denotes a predicate which does not support bloom filter.
    /// That is,
    /// - only keep the rows in |row_ranges| which satisfy any predicate that supports bloom filter in |predicates|.
    ///
    /// prerequisite:
    /// - if the original relationship between |predicates| is OR, all of them need to support bloom filter.
    /// - if the original relationship between |predicates| is AND, at least one of them need to support bloom filter.
    Status original_bloom_filter(const std::vector<const ::starrocks::ColumnPredicate*>& p, SparseRange<>* ranges,
                                 const IndexReadOptions& opts);

    Status ngram_bloom_filter(const std::vector<const ::starrocks::ColumnPredicate*>& p, SparseRange<>* ranges,
                              const IndexReadOptions& opts);

    Status load_ordinal_index(const IndexReadOptions& opts);

    Status new_inverted_index_iterator(const std::shared_ptr<TabletIndex>& index_meta, InvertedIndexIterator** iterator,
                                       const SegmentReadOptions& opts, const IndexReadOptions& index_opt);

    uint32_t num_rows() const { return _segment->num_rows(); }

    void print_debug_info() { _ordinal_index->print_debug_info(); }

    size_t mem_usage() const;

    const std::string& name() const { return _name; }

    const std::vector<std::unique_ptr<ColumnReader>>* sub_readers() const { return _sub_readers.get(); }

    // The flat JSON writer keeps two internal sub-columns in the same list as the user paths:
    // "nulls" first when the column is nullable, "remain" last when a remain column exists, see
    // FlatJsonColumnWriter::_init_flat_writers. They are addressed by position, never by name -- a
    // user JSON key is allowed to be called "nulls" or "remain". This is the [begin, end) range of
    // sub-readers that carry user paths.
    std::pair<size_t, size_t> user_sub_reader_range() const {
        const size_t num_sub_readers = _sub_readers == nullptr ? 0 : _sub_readers->size();
        const size_t begin = (is_nullable() && num_sub_readers > 0) ? 1 : 0;
        const size_t end = (_has_remain && num_sub_readers > begin) ? num_sub_readers - 1 : num_sub_readers;
        return {begin, end};
    }

    bool is_flat_json() const { return _is_flat_json; }
    bool has_remain_json() const { return _has_remain; }
    // Value stats of a JSON-typed flat JSON sub-column, nullptr when the segment has none.
    const JsonValueStatsPB* json_value_stats() const { return _json_value_stats.get(); }

    // Return the pointer to the remain filter if it exists, otherwise return nullptr.
    const BloomFilter* get_remain_filter() const { return _remain_filter ? _remain_filter.get() : nullptr; }

private:
    StatusOr<std::unique_ptr<ColumnIterator>> _new_json_iterator(ColumnAccessPath* path = nullptr,
                                                                 const TabletColumn* column = nullptr);

    const std::string& file_name() const { return _segment->file_name(); }
    template <bool is_original_bf>
    Status bloom_filter(const std::vector<const ColumnPredicate*>& predicates, SparseRange<>* row_ranges,
                        const IndexReadOptions& opts);
    struct private_type {
        explicit private_type(int) {}
    };

    constexpr static uint8_t kIsNullableMask = 1;
    constexpr static uint8_t kHasAllDictEncodedMask = 2;
    constexpr static uint8_t kAllDictEncodedMask = 4;

    Status _init(ColumnMetaPB* meta, const TabletColumn* column);

    Status _load_zonemap_index(const IndexReadOptions& opts);
    Status _load_bitmap_index(const IndexReadOptions& opts);
    Status _load_bloom_filter_index(const IndexReadOptions& opts);

    // After a lazy load (an index replacing its meta, a compression dictionary) this reader's mem_usage()
    // drops |released| bytes and gains |added| bytes. Reports the change to the segment, which keeps the
    // total of its column readers, and updates the segment's cache charge.
    void _update_mem_usage_after_load(size_t released, size_t added);

    // true when this column carries a compression-dictionary page.
    bool has_zstd_compression_dict() const { return _zstd_compression_dict_page_pointer.size > 0; }
    // build the shared DDict once (per segment, per column) by bootstrap
    // reading the compression-dict page directly through PageIO (NOT read_page, which
    // would re-enter the OnceFlag on the same thread and deadlock).
    Status _ensure_zstd_compression_ddict(const ColumnIteratorOptions& iter_opts);

    // Build a fresh BitmapIndexReader backed by a standalone .idx file
    // (Index Delta Group payload). Used when IndexReadOptions carries an
    // IDG entry that supersedes the segment footer's bitmap meta. The
    // returned iterator owns its file handle and reader; the cached
    // _bitmap_index footer reader is left untouched.
    // `encryption_meta` is the IDG entry's serialized EncryptionMetaPB
    // (empty when encryption is off); when non-empty it is unwrapped and
    // passed through RandomAccessFileOptions so that the .idx file is
    // read as cleartext rather than ciphertext.
    Status _new_idg_backed_bitmap_index_iterator(const IndexReadOptions& opts, const std::string& idx_filename,
                                                 const std::string& encryption_meta, int64_t file_size,
                                                 BitmapIndexIterator** iterator);

    // Determines the logical type to use when parsing zone map values for predicate filtering,
    // handling type mismatches between column and predicate types after fast schema evolution
    LogicalType _get_zone_map_parse_type(const ColumnPredicate* predicate) const;
    Status _parse_zone_map(LogicalType type, const ZoneMapPB& zm, ZoneMapDetail* detail) const;
    Status _parse_zone_map(const TypeInfoPtr& type_info, const ZoneMapPB& zm, ZoneMapDetail* detail) const;

    Status _calculate_row_ranges(const std::vector<uint32_t>& page_indexes, SparseRange<>* row_ranges);

    template <CompoundNodeType PredRelation>
    Status _zone_map_filter(const std::vector<const ColumnPredicate*>& predicates, const ColumnPredicate* del_predicate,
                            std::unordered_set<uint32_t>* del_partial_filtered_pages, std::vector<uint32_t>* pages,
                            const Range<>* src_range);

    Status _load_inverted_index(const std::shared_ptr<TabletIndex>& index_meta, const SegmentReadOptions& opts,
                                const IndexReadOptions& index_opt);

    NgramBloomFilterReaderOptions _get_reader_options_for_ngram() const;

    bool _inverted_index_loaded() const { return invoked(_inverted_index_load_once); }

    StatusOr<std::unique_ptr<ColumnIterator>> _create_merge_struct_iter(ColumnAccessPath* path,
                                                                        const TabletColumn* column);

    void _update_sub_reader_pos(const TabletColumn* column, int pos);

    // ColumnReader will be resident in memory. When there are many columns in the table,
    // the meta in ColumnReader takes up a lot of memory,
    // and now the content that is not needed in Meta is not saved to ColumnReader
    LogicalType _column_type = TYPE_UNKNOWN;
    std::unique_ptr<GeoTypeDescriptor> _geo_descriptor;
    [[maybe_unused]] LogicalType _column_child_type = TYPE_UNKNOWN;
    int32_t _column_length = 0; // Original column length from segment footer
    PagePointer _dict_page_pointer;
    IndexRootPages _index_root_pages;
    // Read side of the per-column ZSTD compression dictionary. Copied from
    // ColumnMetaPB.zstd_compression_dict_page in _init (size 0 when the column has none).
    // The DDict is built once per (segment, column) and then referenced on every
    // data-page decompression.
    PagePointer _zstd_compression_dict_page_pointer;
    std::shared_ptr<compression::ZstdDDict> _zstd_compression_ddict;
    OnceFlag _zstd_compression_ddict_once;
    uint64_t _total_mem_footprint = 0;
    uint32 _column_unique_id = std::numeric_limits<uint32_t>::max();

    // initialized in init(), used for create PageDecoder
    const EncodingInfo* _encoding_info = nullptr;
    const BlockCompressionCodec* _compress_codec = nullptr; // initialized in init()

    std::unique_ptr<ZoneMapIndexPB> _zonemap_index_meta;
    std::unique_ptr<OrdinalIndexPB> _ordinal_index_meta;
    std::unique_ptr<BitmapIndexPB> _bitmap_index_meta;
    std::unique_ptr<BloomFilterIndexPB> _bloom_filter_index_meta;
    std::unique_ptr<BuiltinInvertedIndexPB> _builtin_inverted_index_meta;

    std::unique_ptr<ZoneMapIndexReader> _zonemap_index;
    std::unique_ptr<OrdinalIndexReader> _ordinal_index;
    std::unique_ptr<BitmapIndexReader> _bitmap_index;
    std::unique_ptr<BloomFilterIndexReader> _bloom_filter_index;
    std::unique_ptr<InvertedReader> _inverted_index;
    std::atomic<bool> _gin_ngram_loaded{false};

    std::unique_ptr<ZoneMapPB> _segment_zone_map;

    using SubReaderList = std::vector<std::unique_ptr<ColumnReader>>;
    std::unique_ptr<SubReaderList> _sub_readers;
    // Only used for struct column right now
    // Use column names and unique IDs to distinguish sub-columns.
    // The unnique id is always -1 for historical data, so the column name is needed.
    // After support add/drop field for struct column, the following scenarios might occur:
    //   1. Drop field v1
    //   2. Add field v1
    // The field `v1` in step 2 is different from the `v1` in step 1 and needs to be distinguished,
    // So we also need to unqiue id.
    struct SubReaderId {
        std::string name;
        int32_t id;

        bool operator==(const SubReaderId& other) const { return id == other.id && name == other.name; }

        bool operator<(const SubReaderId& other) const {
            if (id != other.id) {
                return id < other.id;
            }
            return name < other.name;
        }
    };
    std::map<SubReaderId, int> _sub_reader_pos;

    // Pointer to its father segment, as the column reader
    // is never released before the end of the parent's life cycle,
    // so here we just use a normal pointer
    Segment* _segment = nullptr;

    uint8_t _flags = 0;
    // counter to record the reader's mem usage, sub readers excluded.
    // Once the segment holds this reader, change it only through _update_mem_usage_after_load(): the
    // segment's total of its column readers misses any change made directly.
    std::atomic<size_t> _meta_mem_usage = 0;

    // only for json flat column
    std::string _name;
    bool _is_flat_json = false;
    bool _has_remain = false;
    std::unique_ptr<BloomFilter> _remain_filter;
    std::unique_ptr<JsonValueStatsPB> _json_value_stats;

    // only used for inverted index load
    OnceFlag _inverted_index_load_once;
};

} // namespace starrocks
