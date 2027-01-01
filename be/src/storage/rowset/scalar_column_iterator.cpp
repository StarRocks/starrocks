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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/column_reader.cpp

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

#include "storage/rowset/scalar_column_iterator.h"

#include <algorithm>

#include "base/bit/bitmap.h"
#include "base/hash/hash.h"
#include "base/phmap/phmap.h"
#include "cache/mem_cache/page_handle_fwd.h"
#include "column/column_hash.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/status.h"
#include "storage/lake/index_delta_group.h"
#include "storage/lake/index_delta_group_loader.h"
#include "storage/olap_common.h"
#include "storage/rowset/binary_dict_page.h"
#include "storage/rowset/bitshuffle_page.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/dict_page.h"
#include "storage/rowset/encoding_info.h"
#include "storage_primitive/column_predicate_factory.h"
#include "types/datum.h"
#include "types/logical_type.h"

namespace starrocks {

namespace {

constexpr size_t kDictLookupHashThreshold = 100;

} // namespace

ScalarColumnIterator::ScalarColumnIterator(ColumnReader* reader) : _reader(reader) {}

ScalarColumnIterator::~ScalarColumnIterator() = default;

Status ScalarColumnIterator::init(const ColumnIteratorOptions& opts) {
    _opts = opts;

    IndexReadOptions index_opts;
    index_opts.use_page_cache = !opts.temporary_data && opts.use_page_cache && !config::disable_storage_page_cache &&
                                config::enable_ordinal_index_memory_page_cache;
    index_opts.lake_io_opts = opts.lake_io_opts;
    index_opts.read_file = _opts.read_file;
    index_opts.stats = _opts.stats;
    RETURN_IF_ERROR(_reader->load_ordinal_index(index_opts));
    _opts.stats->total_columns_data_page_count += _reader->num_data_pages();

    // One-shot IDG probe (lake only). If the fast path has published a
    // sidecar .idx file covering this (segment, col_unique_id, <BF flavor>),
    // remember it so that has_{original,ngram}_bloom_filter_index() and
    // get_row_ranges_by_bloom_filter() surface it to the pruning gates
    // above. Without this bit both would short-circuit on the footer-only
    // `_reader->has_bloom_filter_index()` and the .idx file would never
    // participate in read-side filtering until compaction materialized the
    // payload back into the segment footer. At most one flavor per column.
    if (_opts.idg_loader != nullptr && _opts.col_unique_id >= 0) {
        TabletSegmentId tsid(_opts.tablet_id, _opts.segment_id);
        lake::IndexDeltaGroupList list;
        Status st = _opts.idg_loader->load(tsid, _opts.query_version, &list);
        if (st.ok()) {
            for (const auto& e : list) {
                for (const auto& k : e.keys) {
                    if (k.col_unique_id != _opts.col_unique_id) continue;
                    if (k.index_type == IndexType::NGRAMBF) {
                        _has_idg_ngram_bf = true;
                    } else if (k.index_type == IndexType::BLOOM_FILTER) {
                        _has_idg_original_bf = true;
                    }
                }
                if (_has_idg_ngram_bf || _has_idg_original_bf) {
                    break;
                }
            }
        }
    }

    if (_reader->encoding_info()->encoding() != DICT_ENCODING) {
        return Status::OK();
    }
    LogicalType column_type = delegate_type(_reader->column_type());
    DCHECK(supports_dict_encoding(column_type))
            << strings::Substitute("dict encoding with unsupported $0 field type", column_type);
    switch (column_type) {
    case TYPE_CHAR:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_CHAR>;
        break;
    case TYPE_VARCHAR:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_VARCHAR>;
        break;
    case TYPE_SMALLINT:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_SMALLINT>;
        break;
    case TYPE_INT:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_INT>;
        break;
    case TYPE_BIGINT:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_BIGINT>;
        break;
    case TYPE_LARGEINT:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_LARGEINT>;
        break;
    case TYPE_FLOAT:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_FLOAT>;
        break;
    case TYPE_DOUBLE:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_DOUBLE>;
        break;
    case TYPE_DATE:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_DATE>;
        break;
    case TYPE_DATETIME:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_DATETIME>;
        break;
    case TYPE_DECIMALV2:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_DECIMALV2>;
        break;
    case TYPE_JSON:
        _init_dict_decoder_func = &ScalarColumnIterator::_do_init_dict_decoder<TYPE_JSON>;
        break;
    default:
        return Status::NotSupported(strings::Substitute("dict encoding with unsupported $0 field type", column_type));
    }

    // TODO: The following logic is primarily used for optimizing queries for VARCHAR/CHAR types during
    // dictionary encoding. Can we also optimize queries for non-TYPE_VARCHAR types?
    if (column_type != TYPE_VARCHAR && column_type != TYPE_CHAR && column_type != TYPE_JSON) {
        return Status::OK();
    }
    if (opts.check_dict_encoding) {
        if (_reader->has_all_dict_encoded()) {
            _all_dict_encoded = _reader->all_dict_encoded();
            // if _all_dict_encoded is true, load dictionary page into memory for `dict_lookup`.
            RETURN_IF(!_all_dict_encoded, Status::OK());
            if (column_type == TYPE_VARCHAR) {
                RETURN_IF_ERROR(_load_dict_page<TYPE_VARCHAR>());
            } else if (column_type == TYPE_JSON) {
                RETURN_IF_ERROR(_load_dict_page<TYPE_JSON>());
            } else {
                RETURN_IF_ERROR(_load_dict_page<TYPE_CHAR>());
            }
        } else if (_reader->num_rows() > 0) {
            // old version segment file dost not have `all_dict_encoded`, in order to check
            // whether all data pages are using dict encoding, must load the last data page
            // and check its encoding.
            ordinal_t last_row = _reader->num_rows() - 1;
            RETURN_IF_ERROR(seek_to_ordinal(last_row));
            _all_dict_encoded = _page->encoding_type() == DICT_ENCODING;
        }
    }

    if (_all_dict_encoded && column_type == TYPE_CHAR) {
        _decode_dict_codes_func = &ScalarColumnIterator::_do_decode_dict_codes<TYPE_CHAR>;
        _dict_lookup_func = &ScalarColumnIterator::_do_dict_lookup<TYPE_CHAR>;
        _next_dict_codes_func = &ScalarColumnIterator::_do_next_dict_codes<TYPE_CHAR>;
        _next_batch_dict_codes_func = &ScalarColumnIterator::_do_next_batch_dict_codes<TYPE_CHAR>;
        _fetch_all_dict_words_func = &ScalarColumnIterator::_fetch_all_dict_words<TYPE_CHAR>;
    } else if (_all_dict_encoded && column_type == TYPE_VARCHAR) {
        _decode_dict_codes_func = &ScalarColumnIterator::_do_decode_dict_codes<TYPE_VARCHAR>;
        _dict_lookup_func = &ScalarColumnIterator::_do_dict_lookup<TYPE_VARCHAR>;
        _next_dict_codes_func = &ScalarColumnIterator::_do_next_dict_codes<TYPE_VARCHAR>;
        _next_batch_dict_codes_func = &ScalarColumnIterator::_do_next_batch_dict_codes<TYPE_VARCHAR>;
        _fetch_all_dict_words_func = &ScalarColumnIterator::_fetch_all_dict_words<TYPE_VARCHAR>;
    } else if (_all_dict_encoded && column_type == TYPE_JSON) {
        _decode_dict_codes_func = &ScalarColumnIterator::_do_decode_dict_codes<TYPE_JSON>;
        _dict_lookup_func = &ScalarColumnIterator::_do_dict_lookup<TYPE_JSON>;
        _next_dict_codes_func = &ScalarColumnIterator::_do_next_dict_codes<TYPE_JSON>;
        _next_batch_dict_codes_func = &ScalarColumnIterator::_do_next_batch_dict_codes<TYPE_JSON>;
        _fetch_all_dict_words_func = &ScalarColumnIterator::_fetch_all_dict_words<TYPE_JSON>;
    }
    return Status::OK();
}

bool ScalarColumnIterator::is_nullable() {
    return _reader->is_nullable();
}

Status ScalarColumnIterator::seek_to_first() {
    RETURN_IF_ERROR(_reader->seek_to_first(&_page_iter));
    RETURN_IF_ERROR(_read_data_page(_page_iter));

    RETURN_IF_ERROR(_seek_to_pos_in_page(_page.get(), 0));
    _current_ordinal = 0;
    return Status::OK();
}

Status ScalarColumnIterator::seek_to_ordinal(ordinal_t ord) {
    // if current page contains this row, we don't need to seek
    if (_page == nullptr || !_page->contains(ord)) {
        RETURN_IF_ERROR(_reader->seek_at_or_before(ord, &_page_iter));
        RETURN_IF_ERROR(_read_data_page(_page_iter));
    }
    RETURN_IF_ERROR(_seek_to_pos_in_page(_page.get(), ord - _page->first_ordinal()));
    _current_ordinal = ord;
    return Status::OK();
}

Status ScalarColumnIterator::seek_to_ordinal_and_calc_element_ordinal(ordinal_t ord) {
    // if current page contains this row, we don't need to seek
    if (_page == nullptr || !_page->contains(ord)) {
        RETURN_IF_ERROR(_reader->seek_at_or_before(ord, &_page_iter));
        RETURN_IF_ERROR(_read_data_page(_page_iter));
    }
    // The page starts at element `corresponding_element_ordinal`, so the elements before `ord` are the page's sizes
    // summed up to `ord`. The sums are kept for the page and extended only past the furthest row sought so far: no
    // seek decodes more sizes than summing from the page start would, and none of them twice.
    const uint32_t page_index = _page->page_index();
    const ordinal_t pos = ord - _page->first_ordinal();
    if (page_index != _offsets_page) {
        _offsets_page = page_index;
        _page_element_offsets.clear();
        _page_element_offsets.reserve(_page->num_rows() + 1);
        _page_element_offsets.push_back(0);
    }
    const size_t known = _page_element_offsets.size() - 1;
    if (pos > known) {
        RETURN_IF_ERROR(_seek_to_pos_in_page(_page.get(), known));
        _array_size.resize(0);
        size_t size_to_read = pos - known;
        RETURN_IF_ERROR(_page->read(&_array_size, &size_to_read));
        if (size_to_read != pos - known) {
            return Status::Corruption(fmt::format("array size page {} of {} rows: read {} sizes from row {} to {}",
                                                  page_index, _page->num_rows(), size_to_read, known, pos));
        }
        uint64_t elements = _page_element_offsets.back();
        for (auto e : _array_size.get_data()) {
            elements += e;
            _page_element_offsets.push_back(elements);
        }
    }
    _element_ordinal = static_cast<int64_t>(_page->corresponding_element_ordinal() + _page_element_offsets[pos]);
    RETURN_IF_ERROR(_seek_to_pos_in_page(_page.get(), pos));
    _current_ordinal = ord;
    return Status::OK();
}

Status ScalarColumnIterator::_seek_to_pos_in_page(ParsedPage* page, ordinal_t offset_in_page) {
    if (page->offset() == offset_in_page) {
        // fast path, do nothing
        return Status::OK();
    }
    return page->seek(offset_in_page);
}

bool ScalarColumnIterator::_geo_destination_matches(const Column* dst) const {
    const auto* descriptor = _reader->geo_descriptor();
    if (descriptor == nullptr) {
        return true;
    }
    if (dst->is_constant() || (_reader->is_nullable() && !dst->is_nullable())) {
        return false;
    }
    const auto* geo = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(dst));
    return geo != nullptr && geo->descriptor().type == *descriptor;
}

Status ScalarColumnIterator::next_batch(size_t* n, Column* dst) {
    DCHECK(_geo_destination_matches(dst)) << "GEO read destination descriptor mismatch";
    size_t remaining = *n;
    size_t prev_bytes = dst->byte_size();
    bool contain_deleted_row = (dst->delete_state() != DEL_NOT_SATISFIED);
    while (remaining > 0) {
        if (_page->remaining() == 0) {
            bool eos = false;
            RETURN_IF_ERROR(_load_next_page(&eos));
            if (eos) {
                // release shareBufferStream
                if (config::io_coalesce_lake_read_enable && _opts.is_io_coalesce) {
                    auto shared_buffer_stream = dynamic_cast<SharedBufferedInputStream*>(_opts.read_file);
                    if (shared_buffer_stream != nullptr) {
                        shared_buffer_stream->release();
                    }
                }
                break;
            }
        }
        contain_deleted_row = contain_deleted_row || _contains_deleted_row(_page->page_index());
        // number of rows to be read from this page
        size_t nread = remaining;
        RETURN_IF_ERROR(_page->read(dst, &nread));
        _current_ordinal += nread;
        remaining -= nread;
    }
    dst->set_delete_state(contain_deleted_row ? DEL_PARTIAL_SATISFIED : DEL_NOT_SATISFIED);
    *n -= remaining;
    _opts.stats->bytes_read += static_cast<int64_t>(dst->byte_size() - prev_bytes);
    return Status::OK();
}

Status ScalarColumnIterator::null_count(size_t* count) {
    if (!_reader->is_nullable()) {
        *count = 0;
        return Status::OK();
    }
    bool eos = false;
    while (!eos) {
        ASSIGN_OR_RETURN(size_t page_null_count, _page->read_null_count());
        *count += page_null_count;
        _current_ordinal += _page->num_rows();
        RETURN_IF_ERROR(_load_next_page(&eos));
        if (eos) {
            // release shareBufferStream
            if (config::io_coalesce_lake_read_enable && _opts.is_io_coalesce) {
                auto shared_buffer_stream = dynamic_cast<SharedBufferedInputStream*>(_opts.read_file);
                if (shared_buffer_stream != nullptr) {
                    shared_buffer_stream->release();
                }
            }
            break;
        }
    }
    _opts.stats->bytes_read += static_cast<int64_t>(*count);
    return Status::OK();
}

Status ScalarColumnIterator::next_batch(const SparseRange<>& range, Column* dst) {
    DCHECK(_geo_destination_matches(dst)) << "GEO read destination descriptor mismatch";
    auto read_func = [](ParsedPage* page, Column* column, const SparseRange<>& read_range) -> Status {
        return page->read(column, read_range);
    };
    return _next_batch_template(range, dst, read_func);
}

template <typename ReadFunc>
Status ScalarColumnIterator::_next_batch_template(const SparseRange<>& range, Column* dst, ReadFunc&& read_func) {
    size_t prev_bytes = dst->byte_size();
    SparseRangeIterator<> iter = range.new_iterator();
    size_t end_ord = _page->first_ordinal() + _page->num_rows();
    bool contain_deleted_row = (dst->delete_state() != DEL_NOT_SATISFIED);
    SparseRange<> read_range;
    // range is empty should only occur when array column is nullable
    DCHECK(range.empty() || (range.begin() == _current_ordinal));

    // read data from discontinuous ranges in multiple pages
    // data in the same data page will be read together in one function call
    // to reduce the overhead of multiple function calls
    while (iter.has_more()) {
        if (_page->remaining() == 0 && iter.begin() == end_ord) {
            // next row is the first row of next page
            // do _load_next_page directly to avoid seek_page
            _opts.stats->block_seek_num += 1;
            bool eos = false;
            RETURN_IF_ERROR(_load_next_page(&eos));
            if (eos) {
                // release shareBufferStream
                if (config::io_coalesce_lake_read_enable && _opts.is_io_coalesce) {
                    auto shared_buffer_stream = dynamic_cast<SharedBufferedInputStream*>(_opts.read_file);
                    if (shared_buffer_stream != nullptr) {
                        shared_buffer_stream->release();
                    }
                }
                break;
            }
            end_ord = _page->first_ordinal() + _page->num_rows();
        } else if (iter.begin() >= end_ord) {
            // next row is not in current page
            // seek data page first
            _opts.stats->block_seek_num += 1;
            RETURN_IF_ERROR(seek_to_ordinal(iter.begin()));
            end_ord = _page->first_ordinal() + _page->num_rows();
        }

        _current_ordinal = iter.begin();
        if (end_ord > _current_ordinal) {
            // the data of current_range is in current page
            // add current_range into read_range
            Range<> r = iter.next(end_ord - _current_ordinal);
            read_range.add(Range<>(r.begin() - _page->first_ordinal(), r.end() - _page->first_ordinal()));
            _current_ordinal += r.span_size();
        }

        if (iter.begin() >= end_ord) {
            // next row is not in current page which means all ranges in
            // current page have been added in read range
            // read current page data first
            contain_deleted_row = contain_deleted_row || _contains_deleted_row(_page->page_index());
            RETURN_IF_ERROR(read_func(_page.get(), dst, read_range));
            read_range.clear();
        }
    }

    if (!read_range.empty()) {
        // read data left if read range is not empty
        contain_deleted_row = contain_deleted_row || _contains_deleted_row(_page->page_index());
        RETURN_IF_ERROR(read_func(_page.get(), dst, read_range));
        read_range.clear();
    }
    dst->set_delete_state(contain_deleted_row ? DEL_PARTIAL_SATISFIED : DEL_NOT_SATISFIED);
    _opts.stats->bytes_read += (dst->byte_size() - prev_bytes);

    return Status::OK();
}

Status ScalarColumnIterator::next_batch_with_filter(const SparseRange<>& range, Column* dst,
                                                    const std::vector<const ColumnPredicate*>& compound_and_predicates,
                                                    Buffer<uint8_t>* selection, Buffer<uint16_t>* selected_idx,
                                                    size_t* processed_rows) {
    size_t cur_col_size = dst->size();
    uint8_t* cur_sel = selection->data() + cur_col_size;
    uint16_t* cur_idx = selected_idx->data() + cur_col_size;
    auto read_func = [&](ParsedPage* page, Column* column, const SparseRange<>& read_range) -> Status {
        RETURN_IF_ERROR(page->read_with_filter(column, read_range, compound_and_predicates, cur_sel, cur_idx));
        // Update selection and selected_idx pointers to point to the next position
        // after processing this page's data
        size_t total_rows = read_range.span_size();
        cur_sel += total_rows;
        cur_idx += total_rows;
        *processed_rows += total_rows;
        return Status::OK();
    };
    return _next_batch_template(range, dst, read_func);
}

Status ScalarColumnIterator::_load_next_page(bool* eos) {
    // The page iterator is already past the last data page: a previous call
    // consumed the final page and reported eos. Re-entering here is legal --
    // a caller that got a short read may issue one more next_batch() -- so
    // report eos again instead of stepping the ordinal page index out of
    // bounds (DCHECK_LT in OrdinalPageIndexIterator::next()).
    if (!_page_iter.valid()) {
        *eos = true;
        return Status::OK();
    }
    _page_iter.next();
    if (!_page_iter.valid()) {
        *eos = true;
        return Status::OK();
    }

    RETURN_IF_ERROR(_read_data_page(_page_iter));
    RETURN_IF_ERROR(_seek_to_pos_in_page(_page.get(), 0));
    *eos = false;
    return Status::OK();
}

template <LogicalType Type>
Status ScalarColumnIterator::_load_dict_page() {
    DCHECK(_dict_decoder == nullptr);
    // read dictionary page
    Slice dict_data;
    PageFooterPB dict_footer;
    PageHandle dict_page_handle;
    RETURN_IF_ERROR(_reader->read_page(_opts, _reader->get_dict_page_pointer(), &dict_page_handle, &dict_data,
                                       &dict_footer, PageCacheKind::INDEX));
    // ignore dict_footer.dict_page_footer().encoding() due to only
    // PLAIN_ENCODING is supported for dict page right now
    if constexpr (Type == TYPE_CHAR || Type == TYPE_VARCHAR || Type == TYPE_JSON) {
        _dict_decoder = std::make_unique<BinaryPlainPageDecoder<Type>>(dict_data);
    } else {
        _dict_decoder = std::make_unique<BitShufflePageDecoder<Type>>(dict_data);
    }
    _dict_decoder->set_page_handle(std::make_shared<PageHandle>(std::move(dict_page_handle)));
    return _dict_decoder->init();
}

template <LogicalType Type>
Status ScalarColumnIterator::_do_init_dict_decoder() {
    if constexpr (Type == TYPE_CHAR || Type == TYPE_VARCHAR || Type == TYPE_JSON) {
        auto dict_page_decoder = down_cast<BinaryDictPageDecoder<Type>*>(_page->data_decoder());
        if (dict_page_decoder->encoding_type() == DICT_ENCODING) {
            if (_dict_decoder == nullptr) {
                RETURN_IF_ERROR(_load_dict_page<Type>());
            }
            dict_page_decoder->set_dict_decoder(_dict_decoder.get());
        }
    } else {
        auto dict_page_decoder = down_cast<DictPageDecoder<Type>*>(_page->data_decoder());
        if (dict_page_decoder->encoding_type() == DICT_ENCODING) {
            if (_dict_decoder == nullptr) {
                RETURN_IF_ERROR(_load_dict_page<Type>());
            }
            dict_page_decoder->set_dict_decoder(_dict_decoder.get());
        }
    }
    return Status::OK();
}

Status ScalarColumnIterator::_read_data_page(const OrdinalPageIndexIterator& iter) {
    PageHandle handle;
    Slice page_body;
    PageFooterPB footer;
    RETURN_IF_ERROR(_reader->read_page(_opts, iter.page(), &handle, &page_body, &footer));
    RETURN_IF_ERROR(parse_page(&_page, std::move(handle), page_body, footer.data_page_footer(),
                               _reader->encoding_info(), iter.page(), iter.page_index()));

    // dictionary page is read when the first data page that uses it is read,
    // this is to optimize the memory usage: when there is no query on one column, we could
    // release the memory of dictionary page.
    // note that concurrent iterators for the same column won't repeatedly read dictionary page
    // because of page cache.
    if (_init_dict_decoder_func != nullptr) {
        RETURN_IF_ERROR((this->*_init_dict_decoder_func)());
    }
    return Status::OK();
}

Status ScalarColumnIterator::get_row_ranges_by_zone_map(const std::vector<const ColumnPredicate*>& predicates,
                                                        const ColumnPredicate* del_predicate, SparseRange<>* row_ranges,
                                                        CompoundNodeType pred_relation, const Range<>* src_range) {
    DCHECK(row_ranges->empty());
    if (_reader->has_zone_map()) {
        if (!_delete_partial_satisfied_pages.has_value()) {
            _delete_partial_satisfied_pages.emplace();
        }

        IndexReadOptions opts;
        opts.use_page_cache = !_opts.temporary_data && _opts.use_page_cache && !config::disable_storage_page_cache &&
                              config::enable_zonemap_index_memory_page_cache;
        opts.lake_io_opts = _opts.lake_io_opts;
        opts.read_file = _opts.read_file;
        opts.stats = _opts.stats;
        RETURN_IF_ERROR(_reader->zone_map_filter(predicates, del_predicate, &_delete_partial_satisfied_pages.value(),
                                                 row_ranges, opts, pred_relation, src_range));
    } else {
        row_ranges->add({0, static_cast<rowid_t>(_reader->num_rows())});
    }
    return Status::OK();
}

bool ScalarColumnIterator::has_original_bloom_filter_index() const {
    // Footer-embedded original BF (legacy segment rewrite or inline build
    // during ingest) OR IDG-backed original BF (lake ADD INDEX fast path
    // applied to `bloom_filter_columns` property). Without the
    // `_has_idg_original_bf` branch the fast-path sidecar is invisible to
    // the read-side pruning gate above.
    return _reader->has_original_bloom_filter_index() || _has_idg_original_bf;
}

bool ScalarColumnIterator::has_ngram_bloom_filter_index() const {
    // Footer-embedded NGRAMBF (legacy segment rewrite) OR IDG-backed
    // NGRAMBF (lake ADD INDEX fast path). Without the `_has_idg_ngram_bf`
    // branch, upper read-side pruning would skip fast-path-built NGRAMBF
    // entirely until a compaction merges the sidecar back into the footer.
    return _reader->has_ngram_bloom_filter_index() || _has_idg_ngram_bf;
}

Status ScalarColumnIterator::get_row_ranges_by_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                                            SparseRange<>* row_ranges) {
    // The gate must include IDG-backed bloom filters (original or NGRAMBF),
    // otherwise the standalone .idx file published by the lake fast path
    // never reaches the bloom filter evaluation. `_reader->has_bloom_filter_index()`
    // only reports the footer pointer, which is always null for IDG-only
    // indexes.
    RETURN_IF(!_reader->has_bloom_filter_index() && !_has_idg_ngram_bf && !_has_idg_original_bf, Status::OK());

    bool support_original_bloom_filter = false;
    bool support_ngram_bloom_filter = false;
    // bloom filter index can only be either original bloom filter or ngram bloom filter
    if (_reader->has_original_bloom_filter_index() || _has_idg_original_bf) {
        support_original_bloom_filter =
                std::ranges::any_of(predicates, [](const auto* pred) { return pred->support_original_bloom_filter(); });
    } else if (_reader->has_ngram_bloom_filter_index() || _has_idg_ngram_bf) {
        support_ngram_bloom_filter =
                std::ranges::any_of(predicates, [](const auto* pred) { return pred->support_ngram_bloom_filter(); });
    }

    if (!support_original_bloom_filter && !support_ngram_bloom_filter) {
        return Status::OK();
    }

    IndexReadOptions opts;
    opts.use_page_cache = !_opts.temporary_data && !config::disable_storage_page_cache && _opts.use_page_cache;
    opts.lake_io_opts = _opts.lake_io_opts;
    opts.read_file = _opts.read_file;
    opts.stats = _opts.stats;
    // Thread IDG context into IndexReadOptions so ColumnReader::ngram_bloom_filter
    // can pick up the sidecar .idx file when the footer does not carry the
    // NGRAMBF payload. Leaving these at their defaults (nullptr loader) keeps
    // the legacy footer path.
    opts.idg_loader = _opts.idg_loader;
    opts.tablet_id = _opts.tablet_id;
    opts.segment_id = _opts.segment_id;
    opts.query_version = _opts.query_version;
    opts.col_unique_id = _opts.col_unique_id;
    // filter data using bloom filter or ngram bloom filter
    if (support_original_bloom_filter) {
        RETURN_IF_ERROR(_reader->original_bloom_filter(predicates, row_ranges, opts));
    } else {
        RETURN_IF_ERROR(_reader->ngram_bloom_filter(predicates, row_ranges, opts));
    }
    return Status::OK();
}

int ScalarColumnIterator::dict_lookup(const Slice& word) {
    DCHECK(all_page_dict_encoded());
    return (this->*_dict_lookup_func)(word);
}

void ScalarColumnIterator::dict_lookup_batch(const std::vector<Datum>& words, std::vector<int>* codes) {
    DCHECK(all_page_dict_encoded());
    if (words.empty()) {
        return;
    }

    const size_t dict_sz = static_cast<size_t>(dict_size());
    if (std::max(dict_sz, words.size()) < kDictLookupHashThreshold) {
        for (const auto& word : words) {
            if (int code = dict_lookup(word.get_slice()); code >= 0) {
                codes->emplace_back(code);
            }
        }
        return;
    }

    switch (delegate_type(_reader->column_type())) {
    case TYPE_CHAR:
        _do_dict_lookup_batch<TYPE_CHAR>(words, codes);
        break;
    case TYPE_VARCHAR:
        _do_dict_lookup_batch<TYPE_VARCHAR>(words, codes);
        break;
    case TYPE_JSON:
        _do_dict_lookup_batch<TYPE_JSON>(words, codes);
        break;
    default:
        for (const auto& word : words) {
            if (int code = dict_lookup(word.get_slice()); code >= 0) {
                codes->emplace_back(code);
            }
        }
        break;
    }
}

Status ScalarColumnIterator::next_dict_codes(size_t* n, Column* dst) {
    DCHECK(all_page_dict_encoded());
    return (this->*_next_dict_codes_func)(n, dst);
}

Status ScalarColumnIterator::next_dict_codes(const SparseRange<>& range, Column* dst) {
    DCHECK(all_page_dict_encoded());
    return (this->*_next_batch_dict_codes_func)(range, dst);
}

Status ScalarColumnIterator::decode_dict_codes(const int32_t* codes, size_t size, Column* words) {
    DCHECK(all_page_dict_encoded());
    return (this->*_decode_dict_codes_func)(codes, size, words);
}

Status ScalarColumnIterator::fetch_all_dict_words(std::vector<Slice>* words) const {
    DCHECK(all_page_dict_encoded());
    return (this->*_fetch_all_dict_words_func)(words);
}

template <LogicalType Type>
Status ScalarColumnIterator::_fetch_all_dict_words(std::vector<Slice>* words) const {
    auto dict = down_cast<BinaryPlainPageDecoder<Type>*>(_dict_decoder.get());
    uint32_t words_count = dict->count();
    words->reserve(words_count);
    for (uint32_t i = 0; i < words_count; i++) {
        if constexpr (Type != TYPE_CHAR) {
            words->emplace_back(dict->string_at_index(i));
        } else {
            Slice s = dict->string_at_index(i);
            s.size = strnlen(s.data, s.size);
            words->emplace_back(s);
        }
    }
    return Status::OK();
}

template <LogicalType Type>
int ScalarColumnIterator::_do_dict_lookup(const Slice& word) {
    auto dict = down_cast<BinaryPlainPageDecoder<Type>*>(_dict_decoder.get());
    return dict->find(word);
}

template <LogicalType Type>
void ScalarColumnIterator::_do_dict_lookup_batch(const std::vector<Datum>& words, std::vector<int>* codes) {
    auto dict = down_cast<BinaryPlainPageDecoder<Type>*>(_dict_decoder.get());
    const size_t dict_sz = static_cast<size_t>(dict->dict_size());

    if (words.size() <= dict_sz) {
        phmap::flat_hash_set<Slice, SliceHash, SliceNormalEqual> values;
        values.reserve(words.size());
        for (const auto& word : words) {
            values.emplace(word.get_slice());
        }

        codes->reserve(codes->size() + std::min(values.size(), dict_sz));
        for (uint32_t i = 0; i < dict_sz; i++) {
            if (values.find(dict->string_at_index(i)) != values.end()) {
                codes->emplace_back(i);
            }
        }
    } else {
        phmap::flat_hash_map<Slice, int, SliceHash, SliceNormalEqual> dict_map;
        dict_map.reserve(dict_sz);
        for (uint32_t i = 0; i < dict_sz; i++) {
            dict_map.emplace(dict->string_at_index(i), i);
        }

        phmap::flat_hash_set<int> code_set;
        code_set.reserve(dict_sz);
        codes->reserve(codes->size() + dict_sz);
        for (const auto& word : words) {
            auto iter = dict_map.find(word.get_slice());
            if (iter != dict_map.end() && code_set.emplace(iter->second).second) {
                codes->emplace_back(iter->second);
            }
        }
    }
}

template <LogicalType Type>
Status ScalarColumnIterator::_do_next_dict_codes(size_t* n, Column* dst) {
    size_t remaining = *n;
    bool contain_delted_row = false;
    while (remaining > 0) {
        if (_page->remaining() == 0) {
            bool eos = false;
            RETURN_IF_ERROR(_load_next_page(&eos));
            if (eos) {
                break;
            }
        }
        DCHECK(_page->encoding_type() == DICT_ENCODING);

        contain_delted_row = contain_delted_row || _contains_deleted_row(_page->page_index());
        // number of rows to be read from this page
        size_t nread = remaining;
        RETURN_IF_ERROR(_page->read_dict_codes(dst, &nread));
        _current_ordinal += nread;
        remaining -= nread;
        _opts.stats->bytes_read += static_cast<int64_t>(nread * sizeof(int32_t));
    }
    dst->set_delete_state(contain_delted_row ? DEL_PARTIAL_SATISFIED : DEL_NOT_SATISFIED);
    *n -= remaining;
    return Status::OK();
}

template <LogicalType Type>
Status ScalarColumnIterator::_do_next_batch_dict_codes(const SparseRange<>& range, Column* dst) {
    bool contain_deleted_row = false;
    SparseRangeIterator<> iter = range.new_iterator();
    size_t end_ord = _page->first_ordinal() + _page->num_rows();
    SparseRange<> read_range;

    DCHECK(range.empty() || range.begin() == _current_ordinal);
    // similar to ScalarColumnIterator::next_batch
    while (iter.has_more()) {
        if (_page->remaining() == 0 && iter.begin() == end_ord) {
            _opts.stats->block_seek_num += 1;
            bool eos = false;
            RETURN_IF_ERROR(_load_next_page(&eos));
            if (eos) {
                break;
            }
            end_ord = _page->first_ordinal() + _page->num_rows();
        } else if (iter.begin() >= end_ord) {
            _opts.stats->block_seek_num += 1;
            RETURN_IF_ERROR(seek_to_ordinal(iter.begin()));
            end_ord = _page->first_ordinal() + _page->num_rows();
        }

        _current_ordinal = iter.begin();
        if (end_ord > _current_ordinal) {
            Range<> r = iter.next(end_ord - _current_ordinal);
            read_range.add(Range<>(r.begin() - _page->first_ordinal(), r.end() - _page->first_ordinal()));
            _current_ordinal += r.span_size();
        }

        if (iter.begin() >= end_ord) {
            contain_deleted_row = contain_deleted_row || _contains_deleted_row(_page->page_index());
            RETURN_IF_ERROR(_page->read_dict_codes(dst, read_range));
            read_range.clear();
        }
    }

    if (!read_range.empty()) {
        contain_deleted_row = contain_deleted_row || _contains_deleted_row(_page->page_index());
        RETURN_IF_ERROR(_page->read_dict_codes(dst, read_range));
        read_range.clear();
    }
    dst->set_delete_state(contain_deleted_row ? DEL_PARTIAL_SATISFIED : DEL_NOT_SATISFIED);

    return Status::OK();
}

template <LogicalType Type>
Status ScalarColumnIterator::_do_decode_dict_codes(const int32_t* codes, size_t size, Column* words) {
    auto dict = down_cast<BinaryPlainPageDecoder<Type>*>(_dict_decoder.get());
    std::vector<Slice> slices;
    slices.reserve(size);
    for (size_t i = 0; i < size; i++) {
        if (codes[i] >= 0) {
            if constexpr (Type != TYPE_CHAR) {
                slices.emplace_back(dict->string_at_index(codes[i]));
            } else {
                Slice s = dict->string_at_index(codes[i]);
                s.size = strnlen(s.data, s.size);
                slices.emplace_back(s);
            }
        } else {
            slices.emplace_back("");
        }
    }
    [[maybe_unused]] bool ok = words->append_strings(slices);
    DCHECK(ok);
    _opts.stats->bytes_read += static_cast<int64_t>(words->byte_size() + BitmapSize(slices.size()));
    return Status::OK();
}

template <typename RowidReaderFunc, typename RangeReaderFunc>
Status ScalarColumnIterator::_fetch_by_rowid_helper(const rowid_t* rowids, size_t size, Column* values,
                                                    RowidReaderFunc&& rowid_reader, RangeReaderFunc&& range_reader) {
    DCHECK(std::is_sorted(rowids, rowids + size));
    RETURN_IF(size == 0, Status::OK());
    size_t prev_bytes = values->byte_size();
    bool contain_deleted_row = (values->delete_state() != DEL_NOT_SATISFIED);
    const rowid_t* cursor = rowids;
    const rowid_t* const end = rowids + size;
    while (cursor != end) {
        RETURN_IF_ERROR(seek_to_ordinal(*cursor));
        contain_deleted_row = contain_deleted_row || _contains_deleted_row(_page->page_index());
        auto last_rowid = implicit_cast<rowid_t>(_page->first_ordinal() + _page->num_rows());
        const rowid_t* next_page_rowid = std::lower_bound(cursor, end, last_rowid);
        if (_page->supports_read_by_rowids()) {
            size_t nread = next_page_rowid - cursor;
            RETURN_IF_ERROR(rowid_reader(_page.get(), values, cursor, &nread));
            cursor += nread;
        } else {
            while (cursor != next_page_rowid) {
                DCHECK_EQ(_current_ordinal, _page->first_ordinal() + _page->offset());
                rowid_t curr = *cursor;
                _current_ordinal = implicit_cast<ordinal_t>(curr);
                RETURN_IF_ERROR(_page->seek(curr - _page->first_ordinal()));
                const rowid_t* contiguous = cursor + 1;
                while ((contiguous != next_page_rowid) && (*contiguous == curr + 1)) {
                    curr = *contiguous++;
                }
                size_t run = contiguous - cursor;
                RETURN_IF_ERROR(range_reader(_page.get(), values, &run));
                _current_ordinal += run;
                cursor = contiguous;
            }
            DCHECK_EQ(_current_ordinal, _page->first_ordinal() + _page->offset());
        }
    }
    values->set_delete_state(contain_deleted_row ? DEL_PARTIAL_SATISFIED : DEL_NOT_SATISFIED);
    _opts.stats->bytes_read += static_cast<int64_t>(values->byte_size() - prev_bytes);
    return Status::OK();
}

Status ScalarColumnIterator::fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values) {
    DCHECK(_geo_destination_matches(values)) << "GEO read destination descriptor mismatch";
    auto rowid_reader = [&](ParsedPage* page, Column* column, const rowid_t* rowid_batch, size_t* count) {
        return page->read_by_rowids(column, rowid_batch, count);
    };
    auto range_reader = [&](ParsedPage* page, Column* column, size_t* count) { return page->read(column, count); };
    return _fetch_by_rowid_helper(rowids, size, values, rowid_reader, range_reader);
}

Status ScalarColumnIterator::fetch_dict_codes_by_rowid(const rowid_t* rowids, size_t size, Column* values) {
    auto rowid_reader = [&](ParsedPage* page, Column* column, const rowid_t* rowid_batch, size_t* count) {
        return page->read_dict_codes_by_rowids(column, rowid_batch, count);
    };
    auto range_reader = [&](ParsedPage* page, Column* column, size_t* count) {
        return page->read_dict_codes(column, count);
    };
    return _fetch_by_rowid_helper(rowids, size, values, rowid_reader, range_reader);
}

int ScalarColumnIterator::dict_size() {
    switch (delegate_type(_reader->column_type())) {
    case TYPE_CHAR: {
        auto dict = down_cast<BinaryPlainPageDecoder<TYPE_CHAR>*>(_dict_decoder.get());
        return static_cast<int>(dict->dict_size());
    }
    case TYPE_VARCHAR: {
        auto dict = down_cast<BinaryPlainPageDecoder<TYPE_VARCHAR>*>(_dict_decoder.get());
        return static_cast<int>(dict->dict_size());
    }
    case TYPE_JSON: {
        auto dict = down_cast<BinaryPlainPageDecoder<TYPE_JSON>*>(_dict_decoder.get());
        return static_cast<int>(dict->dict_size());
    }
    default:
        __builtin_unreachable();
        return 0;
    }
}

bool ScalarColumnIterator::_contains_deleted_row(uint32_t page_index) const {
    if (_reader->has_zone_map() && _delete_partial_satisfied_pages.has_value()) {
        return _delete_partial_satisfied_pages->contains(page_index);
    }
    // if there is no zone map should be treated as DEL_PARTIAL_SATISFIED
    return true;
}

StatusOr<std::vector<std::pair<int64_t, int64_t>>> ScalarColumnIterator::get_io_range_vec(const SparseRange<>& range,
                                                                                          Column* dst) {
    (void)dst;
    std::vector<std::pair<int64_t, int64_t>> res;
    auto reader = get_column_reader();
    if (reader == nullptr) {
        // should't happen
        return Status::InvalidArgument(fmt::format("column reader for {} is nullptr", _opts.read_file->filename()));
    }

    std::vector<std::pair<int, int>> page_index;
    int prev_page_index = -1;
    for (auto index = 0; index < range.size(); index++) {
        auto row_start = range[index].begin();
        auto row_end = range[index].end() - 1;
        OrdinalPageIndexIterator iter_start;
        OrdinalPageIndexIterator iter_end;
        RETURN_IF_ERROR(reader->seek_at_or_before(row_start, &iter_start));
        RETURN_IF_ERROR(reader->seek_at_or_before(row_end, &iter_end));

        if (prev_page_index == iter_start.page_index()) {
            // merge page index
            page_index.back().second = iter_end.page_index();
        } else {
            page_index.emplace_back(iter_start.page_index(), iter_end.page_index());
        }

        prev_page_index = iter_end.page_index();
    }

    for (auto pair : page_index) {
        OrdinalPageIndexIterator iter_start;
        OrdinalPageIndexIterator iter_end;
        RETURN_IF_ERROR(reader->seek_by_page_index(pair.first, &iter_start));
        RETURN_IF_ERROR(reader->seek_by_page_index(pair.second, &iter_end));
        auto offset = iter_start.page().offset;
        auto size = iter_end.page().offset - offset + iter_end.page().size;
        res.emplace_back(offset, size);
    }

    return res;
}

bool ScalarColumnIterator::support_push_down_predicate(
        const std::vector<const ColumnPredicate*>& compound_and_predicates) {
    // Check if there's a binary column != '' predicate
    // This predicate cannot be efficiently pushed down
    for (const auto* pred : compound_and_predicates) {
        if (pred->type() == PredicateType::kNE && pred->type_info()->type() == TYPE_VARCHAR) {
            const Datum& value = pred->value();
            if (!value.is_null()) {
                const Slice& value_slice = value.get_slice();
                if (value_slice.empty()) {
                    // Found binary col <> '' predicate, cannot support push down
                    return false;
                }
            }
        }
    }

    // if this column is low cardinality column, do not push down filter
    if (_reader->has_all_dict_encoded() && _reader->all_dict_encoded()) {
        return false;
    }

    // push down filter is this is varchar, since varchar doesn't support zero copy
    // and copy varchar is a heavy operation
    return _reader->column_type() == TYPE_VARCHAR;
}

} // namespace starrocks
