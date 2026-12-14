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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/zone_map_index.cpp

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

#include "storage/rowset/zone_map_index.h"

#include <bthread/sys_futex.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <type_traits>
#include <utility>

#include "base/hash/unaligned_access.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "common/config_rowset_fwd.h"
#include "common/storage_define.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_env.h"
#include "storage/chunk_helper.h"
#include "storage/rowset/encoding_info.h"
#include "storage/rowset/indexed_column_reader.h"
#include "storage/rowset/indexed_column_writer.h"
#include "storage/types.h"
#include "types/olap_type_infra.h"
#include "types/storage_type_traits.h"
#include "types/type_info.h"

namespace starrocks {

template <LogicalType type>
struct ZoneMapDatumBase {
    using CppType = StorageCppType<type>;
    CppType value;

    virtual ~ZoneMapDatumBase() = default;

    virtual void reset(TypeInfo* type_info) { type_info->set_to_min(&value); }
    virtual void resize_container_for_fit(TypeInfo* type_info, const void* v) {}
    virtual std::string to_zone_map_string(TypeInfo* type_info) const { return type_info->to_string(&value); }
};

template <LogicalType type>
struct ZoneMapDatum final : public ZoneMapDatumBase<type> {};

template <>
struct ZoneMapDatum<TYPE_DECIMAL32> final : public ZoneMapDatumBase<TYPE_DECIMAL32> {
    std::string to_zone_map_string(TypeInfo* type_info) const override {
        return get_decimal_zone_map_string(type_info, &value);
    }
};

template <>
struct ZoneMapDatum<TYPE_DECIMAL64> final : public ZoneMapDatumBase<TYPE_DECIMAL64> {
    std::string to_zone_map_string(TypeInfo* type_info) const override {
        return get_decimal_zone_map_string(type_info, &value);
    }
};

template <>
struct ZoneMapDatum<TYPE_DECIMAL128> final : public ZoneMapDatumBase<TYPE_DECIMAL128> {
    std::string to_zone_map_string(TypeInfo* type_info) const override {
        return get_decimal_zone_map_string(type_info, &value);
    }
};

template <>
struct ZoneMapDatum<TYPE_DECIMAL256> final : public ZoneMapDatumBase<TYPE_DECIMAL256> {
    std::string to_zone_map_string(TypeInfo* type_info) const override {
        return get_decimal_zone_map_string(type_info, &value);
    }
};

template <>
struct ZoneMapDatum<TYPE_CHAR> : public ZoneMapDatumBase<TYPE_CHAR> {
    void resize_container_for_fit(TypeInfo* type_info, const void* v) override {
        static const int INIT_SIZE = 64;
        const Slice* slice = reinterpret_cast<const Slice*>(v);
        if (slice->size > _length) {
            _length = std::max<int>(BitUtil::next_power_of_two(slice->size), INIT_SIZE);
            raw::stl_string_resize_uninitialized(&_value_container, _length);
            value.data = _value_container.data();
            value.size = 0;
        }
    }

    void reset(TypeInfo* type_info) override {
        value.data = _value_container.data();
        value.size = 0;
    }

    int _length = 0;
    std::string _value_container;
};

template <>
struct ZoneMapDatum<TYPE_VARCHAR> final : public ZoneMapDatum<TYPE_CHAR> {};

template <>
struct ZoneMapDatum<TYPE_VARBINARY> final : public ZoneMapDatum<TYPE_CHAR> {
    void resize_container_for_fit(TypeInfo* type_info, const void* v) override {
        static const int INIT_SIZE = 64;
        const Slice* slice = reinterpret_cast<const Slice*>(v);
        if (slice->size > _length) {
            _length = std::max<int>(BitUtil::next_power_of_two(slice->size), INIT_SIZE);
            raw::stl_string_resize_uninitialized(&_value_container, _length);
            value.data = _value_container.data();
            value.size = 0;
        }
    }

    void reset(TypeInfo* type_info) override {
        value.data = _value_container.data();
        value.size = 0;
    }
};

template <LogicalType type>
struct ZoneMap {
    ZoneMapDatum<type> min_value;
    ZoneMapDatum<type> max_value;

    // if both has_null and has_not_null is false, means no rows.
    // if has_null is true and has_not_null is false, means all rows is null.
    // if has_null is false and has_not_null is true, means all rows is not null.
    // if has_null is true and has_not_null is true, means some rows is null and others are not.
    // has_null means whether zone has null value
    bool has_null = false;
    // has_not_null means whether zone has none-null value
    bool has_not_null = false;

    void to_proto(ZoneMapPB* dst, TypeInfo* type_info) const {
        dst->set_min(min_value.to_zone_map_string(type_info));
        dst->set_max(max_value.to_zone_map_string(type_info));
        dst->set_has_null(has_null);
        dst->set_has_not_null(has_not_null);
    }

    void from_proto(const ZoneMapPB& src, TypeInfo* type_info) {
        Slice min_slice(src.min());
        min_value.resize_container_for_fit(type_info, &min_slice);
        type_info->direct_copy(&min_value.value, &min_slice);

        Slice max_slice(src.max());
        max_value.resize_container_for_fit(type_info, &max_slice);
        type_info->direct_copy(&max_value.value, &max_slice);

        has_null = src.has_null();
        has_not_null = src.has_not_null();
    }
};

template <LogicalType type>
class ZoneMapIndexWriterImpl final : public ZoneMapIndexWriter {
    using CppType = StorageCppType<type>;

public:
    // TypeInfo is used for all kinds of types. It is used to change the content of datum of the max/min value.
    // length is only used for CHAR/VARCHAR, and used to allocate enough memory for min/max value.
    explicit ZoneMapIndexWriterImpl(TypeInfo* type_info);

    void enable_truncate_string() override { _truncate_string = true; }

    void add_values(const void* values, size_t count) override;

    void add_nulls(uint32_t count) override { _page_zone_map.has_null |= count > 0; }

    // mark the end of one data page so that we can finalize the corresponding zone map
    Status flush() override;

    std::optional<ZoneMapPB> get_last_zonemap() override;

    Status finish(WritableFile* wfile, ColumnIndexMetaPB* index_meta) override;

    uint64_t size() const override { return _estimated_size; }

private:
    void _truncate_string_minmax_if_needed(ZoneMap<type>* zm);

    void _reset_zone_map(ZoneMap<type>* zone_map) {
        // we should allocate max varchar length and set to max for min value
        zone_map->min_value.reset(_type_info);
        zone_map->max_value.reset(_type_info);
        zone_map->has_null = false;
        zone_map->has_not_null = false;
    }

    TypeInfo* _type_info;
    // memory will be managed by MemPool
    ZoneMap<type> _page_zone_map;
    ZoneMap<type> _segment_zone_map;

    // serialized ZoneMapPB for each data page
    std::vector<std::string> _values;
    uint64_t _estimated_size = 0;

    // Whether truncate the string to `string_prefix_zonemap_prefix_len` length
    bool _truncate_string = false;
};

template <LogicalType type>
ZoneMapIndexWriterImpl<type>::ZoneMapIndexWriterImpl(TypeInfo* type_info) : _type_info(type_info) {
    _reset_zone_map(&_page_zone_map);
    _reset_zone_map(&_segment_zone_map);
}

// Truncate string min/max values at write time to reduce comparison/metadata overhead.
// For max values that are truncated, append 0xFF to preserve an upper bound.
template <LogicalType LT>
void ZoneMapIndexWriterImpl<LT>::_truncate_string_minmax_if_needed(ZoneMap<LT>* zm) {
    if (!_truncate_string) {
        return;
    }
    const size_t kPrefixLen = std::max<int32_t>(8, config::string_prefix_zonemap_prefix_len);
    if constexpr (is_string_type(LT) || is_binary_type(LT)) {
        auto& min_slice = zm->min_value.value;
        auto& max_slice = zm->max_value.value;
        if (min_slice.size > kPrefixLen) {
            min_slice.size = kPrefixLen;
        }
        if (max_slice.size > kPrefixLen) {
            // Safe, original buffer has length > kPrefixLen, ensure buffer has room for 0xFF
            max_slice.data[kPrefixLen] = static_cast<char>(0xFF);
            max_slice.size = kPrefixLen + 1;
        }
    }
}

// FLOAT and DOUBLE zone maps leave NaN out of the minimum and maximum: NaN compares false with every value, so
// std::minmax_element and plain `<` / `>` would let one NaN hide the real minimum or maximum, and MIN and MAX skip
// NaN as well. A zone whose non-null values are all NaN has NaN as its minimum and maximum until a non-NaN value
// arrives. No FLOAT or DOUBLE filter prunes by zone map today: WHERE conjuncts on these columns are not pushed down
// to storage, and the join runtime filters that are pushed down are evaluated row by row. If one ever prunes by
// zone map, `!=` and NOT IN must not drop a zone whose minimum and maximum are both v, since it may still hold NaN
// rows and NaN != v is true.

// The positions of the minimum and the maximum of vals[0, count), count > 0. For FLOAT and DOUBLE they skip
// NaN, and both point to a NaN when every value is NaN.
template <typename T>
static std::pair<const T*, const T*> zone_map_minmax_element(const T* vals, size_t count) {
    if constexpr (std::is_floating_point_v<T>) {
        const T* pmin = nullptr;
        const T* pmax = nullptr;
        for (const T* p = vals; p != vals + count; ++p) {
            if (std::isnan(*p)) {
                continue;
            }
            if (pmin == nullptr) {
                pmin = pmax = p;
            } else if (*p < *pmin) {
                pmin = p;
            } else if (*p > *pmax) {
                pmax = p;
            }
        }
        return pmin == nullptr ? std::make_pair(vals, vals) : std::make_pair(pmin, pmax);
    } else {
        return std::minmax_element(vals, vals + count);
    }
}

// Whether `value` replaces `bound`, the minimum (cmp is std::less) or the maximum (std::greater) of a zone
// that already has non-null values.
template <typename T, typename Cmp>
static bool zone_map_replaces(const T& value, const T& bound, Cmp cmp) {
    if constexpr (std::is_floating_point_v<T>) {
        return !std::isnan(value) && (std::isnan(bound) || cmp(value, bound));
    } else {
        return cmp(value, bound);
    }
}

template <LogicalType type>
void ZoneMapIndexWriterImpl<type>::add_values(const void* values, size_t count) {
    if (count > 0) {
        const auto* vals = reinterpret_cast<const CppType*>(values);
<<<<<<< HEAD
        auto [pmin, pmax] = std::minmax_element(vals, vals + count);
=======
        if constexpr (is_string_type(type)) {
            for (size_t i = 0; i < count; ++i) {
                if (vals[i].size > TypeDescriptor::LARGE_VARCHAR_LENGTH_THRESHOLD) {
                    _invalidate();
                    return;
                }
            }
        }
        auto [pmin, pmax] = zone_map_minmax_element(vals, count);
>>>>>>> f1b558ee6e5... [BugFix][RB-2427] Keep the bits of ±0.0 and NaN in FLOAT/DOUBLE dictionaries and leave NaN out of their zone maps (#73092)

        if (_page_zone_map.has_not_null) {
            if (zone_map_replaces(unaligned_load<CppType>(pmin), _page_zone_map.min_value.value, std::less<>())) {
                _page_zone_map.min_value.resize_container_for_fit(_type_info, pmin);
                _type_info->direct_copy(&_page_zone_map.min_value.value, pmin);
                _truncate_string_minmax_if_needed(&_page_zone_map);
            }
            if (zone_map_replaces(unaligned_load<CppType>(pmax), _page_zone_map.max_value.value, std::greater<>())) {
                _page_zone_map.max_value.resize_container_for_fit(_type_info, pmax);
                _type_info->direct_copy(&_page_zone_map.max_value.value, pmax);
                _truncate_string_minmax_if_needed(&_page_zone_map);
            }
        } else {
            _page_zone_map.min_value.resize_container_for_fit(_type_info, pmin);
            _type_info->direct_copy(&_page_zone_map.min_value.value, pmin);

            _page_zone_map.max_value.resize_container_for_fit(_type_info, pmax);
            _type_info->direct_copy(&_page_zone_map.max_value.value, pmax);
            _truncate_string_minmax_if_needed(&_page_zone_map);
        }
        _page_zone_map.has_not_null = true;
    }
}

template <LogicalType type>
Status ZoneMapIndexWriterImpl<type>::flush() {
    // Update segment zone map.
    if (_page_zone_map.has_not_null) {
        if (_segment_zone_map.has_not_null) {
            if (zone_map_replaces(_page_zone_map.min_value.value, _segment_zone_map.min_value.value, std::less<>())) {
                _segment_zone_map.min_value.resize_container_for_fit(_type_info, &_page_zone_map.min_value.value);
                _type_info->direct_copy(&_segment_zone_map.min_value.value, &_page_zone_map.min_value.value);
                _truncate_string_minmax_if_needed(&_segment_zone_map);
            }
            if (zone_map_replaces(_page_zone_map.max_value.value, _segment_zone_map.max_value.value,
                                  std::greater<>())) {
                _segment_zone_map.max_value.resize_container_for_fit(_type_info, &_page_zone_map.max_value.value);
                _type_info->direct_copy(&_segment_zone_map.max_value.value, &_page_zone_map.max_value.value);
                _truncate_string_minmax_if_needed(&_segment_zone_map);
            }
        } else {
            _segment_zone_map.min_value.resize_container_for_fit(_type_info, &_page_zone_map.min_value.value);
            _type_info->direct_copy(&_segment_zone_map.min_value.value, &_page_zone_map.min_value.value);

            _segment_zone_map.max_value.resize_container_for_fit(_type_info, &_page_zone_map.max_value.value);
            _type_info->direct_copy(&_segment_zone_map.max_value.value, &_page_zone_map.max_value.value);
            _truncate_string_minmax_if_needed(&_segment_zone_map);
        }
        _segment_zone_map.has_not_null = true;
    }

    if (_page_zone_map.has_null) {
        _segment_zone_map.has_null = true;
    }

    ZoneMapPB zone_map_pb;
    _page_zone_map.to_proto(&zone_map_pb, _type_info);
    _reset_zone_map(&_page_zone_map);

    std::string serialized_zone_map;
    bool ret = zone_map_pb.SerializeToString(&serialized_zone_map);
    if (!ret) {
        return Status::InternalError("serialize zone map failed");
    }
    _estimated_size += serialized_zone_map.size() + sizeof(uint32_t);
    _values.push_back(std::move(serialized_zone_map));
    return Status::OK();
}

template <LogicalType type>
std::optional<ZoneMapPB> ZoneMapIndexWriterImpl<type>::get_last_zonemap() {
    if (_values.empty()) {
        return std::nullopt;
    }
    ZoneMapPB zone_map_pb;
    if (!zone_map_pb.ParseFromString(_values.back())) {
        return std::nullopt;
    }
    return zone_map_pb;
}

struct ZoneMapIndexWriterBuilder {
    template <LogicalType ftype>
    std::unique_ptr<ZoneMapIndexWriter> operator()(TypeInfo* type_info) {
        return std::make_unique<ZoneMapIndexWriterImpl<ftype>>(type_info);
    }
};

std::unique_ptr<ZoneMapIndexWriter> ZoneMapIndexWriter::create(TypeInfo* type_info) {
    return field_type_dispatch_zonemap_index(type_info->type(), ZoneMapIndexWriterBuilder(), type_info);
}

template <LogicalType type>
Status ZoneMapIndexWriterImpl<type>::finish(WritableFile* wfile, ColumnIndexMetaPB* index_meta) {
    index_meta->set_type(ZONE_MAP_INDEX);
    ZoneMapIndexPB* meta = index_meta->mutable_zone_map_index();
    // store segment zone map
    _segment_zone_map.to_proto(meta->mutable_segment_zone_map(), _type_info);

    // write out zone map for each data pages
    TypeInfoPtr typeinfo = get_type_info(TYPE_OBJECT);
    IndexedColumnWriterOptions options;
    options.write_ordinal_index = true;
    options.write_value_index = false;
    options.encoding = EncodingInfo::get_default_encoding(TYPE_OBJECT, false);
    options.compression = NO_COMPRESSION; // currently not compressed

    IndexedColumnWriter writer(options, typeinfo, wfile);
    RETURN_IF_ERROR(writer.init());

    for (auto& value : _values) {
        Slice value_slice(value);
        RETURN_IF_ERROR(writer.add(&value_slice));
    }
    return writer.finish(meta->mutable_page_zone_maps());
}

ZoneMapIndexReader::ZoneMapIndexReader() {
    MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->column_zonemap_index_mem_tracker(), sizeof(ZoneMapIndexReader));
}

ZoneMapIndexReader::~ZoneMapIndexReader() {
    MEM_TRACKER_SAFE_RELEASE(RuntimeEnv::GetInstance()->column_zonemap_index_mem_tracker(), mem_usage());
}

StatusOr<bool> ZoneMapIndexReader::load(const IndexReadOptions& opts, const ZoneMapIndexPB& meta) {
    return success_once(_load_once, [&]() {
        Status st = _do_load(opts, meta);
        if (st.ok()) {
            MEM_TRACKER_SAFE_CONSUME(RuntimeEnv::GetInstance()->column_zonemap_index_mem_tracker(),
                                     mem_usage() - sizeof(ZoneMapIndexReader))
        } else {
            _reset();
        }
        return st;
    });
}

Status ZoneMapIndexReader::_do_load(const IndexReadOptions& opts, const ZoneMapIndexPB& meta) {
    IndexedColumnReader reader(meta.page_zone_maps());
    RETURN_IF_ERROR(reader.load(opts));
    std::unique_ptr<IndexedColumnIterator> iter;
    RETURN_IF_ERROR(reader.new_iterator(opts, &iter));

    _page_zone_maps.resize(reader.num_values());

    MutableColumnPtr column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
    // read and cache all page zone maps
    for (int i = 0; i < reader.num_values(); ++i) {
        RETURN_IF_ERROR(iter->seek_to_ordinal(i));
        size_t num_to_read = 1;
        size_t num_read = num_to_read;
        RETURN_IF_ERROR(iter->next_batch(&num_read, column.get()));
        DCHECK(num_to_read == num_read);

        ColumnViewer<TYPE_VARCHAR> viewer(column);
        auto value = viewer.value(0);
        if (!_page_zone_maps[i].ParseFromArray(value.data, value.size)) {
            return Status::Corruption("Failed to parse zone map");
        }

        // Currently if the column type is varchar(length) and the values is all null,
        // a zonemap string of length will be written to the segment file,
        // causing the loaded metadata to occupy a large amount of memory.
        //
        // The main purpose of this code is to optimize the reading of segment files
        // generated by the old version.
        if (_page_zone_maps[i].has_has_not_null() && !_page_zone_maps[i].has_not_null()) {
            delete _page_zone_maps[i].release_min();
            delete _page_zone_maps[i].release_max();
        }
        column->resize(0);
    }
    return Status::OK();
}

size_t ZoneMapIndexReader::mem_usage() const {
    size_t size = sizeof(ZoneMapIndexReader);
    for (const auto& zone_map : _page_zone_maps) {
        size += zone_map.SpaceUsedLong();
    }
    return size;
}

template <LogicalType type>
class ZoneMapIndexQualityJudgerImpl final : public ZoneMapIndexQualityJudger {
public:
    ZoneMapIndexQualityJudgerImpl(TypeInfo* type_info, double overlap_threshold, int32_t sample_pages)
            : _type_info(type_info), _overlap_threshold(overlap_threshold), _sample_pages(sample_pages) {}
    ~ZoneMapIndexQualityJudgerImpl() override = default;

    void feed(const ZoneMapPB& page_zone_map) override;
    CreateIndexDecision make_decision() const override;

private:
    TypeInfo* _type_info;
    const double _overlap_threshold;
    const int32_t _sample_pages;
    std::vector<ZoneMap<type>> _page_zone_maps;
};

struct ZoneMapIndexQualityJudgerBuilder {
    template <LogicalType ftype>
    std::unique_ptr<ZoneMapIndexQualityJudger> operator()(TypeInfo* type_info, double overlap_threshold,
                                                          int32_t sample_pages) {
        return std::make_unique<ZoneMapIndexQualityJudgerImpl<ftype>>(type_info, overlap_threshold, sample_pages);
    }
};

std::unique_ptr<ZoneMapIndexQualityJudger> ZoneMapIndexQualityJudger::create(TypeInfo* type_info,
                                                                             double overlap_threshold,
                                                                             int32_t sample_pages) {
    return field_type_dispatch_zonemap_index(type_info->type(), ZoneMapIndexQualityJudgerBuilder(), type_info,
                                             overlap_threshold, sample_pages);
}

template <LogicalType type>
void ZoneMapIndexQualityJudgerImpl<type>::feed(const ZoneMapPB& proto_zone_map) {
    if (_page_zone_maps.size() < _sample_pages) {
        ZoneMap<type> zone_map;
        zone_map.from_proto(proto_zone_map, _type_info);
        _page_zone_maps.push_back(std::move(zone_map));
    }
}

template <LogicalType type>
struct ZoneMapWrapper {
    const ZoneMap<type>& zone_map;

    ZoneMapWrapper(const ZoneMap<type>& zone_map) : zone_map(zone_map) {}

    bool is_overlap_with(const ZoneMapWrapper& other) const {
        // If either zone map has null values, they can potentially overlap
        // since null values can exist alongside any non-null values
        if (zone_map.has_null || other.zone_map.has_null) {
            return true;
        }

        // For non-null zones, check value range overlap
        return std::max(zone_map.min_value.value, other.zone_map.min_value.value) <=
               std::min(zone_map.max_value.value, other.zone_map.max_value.value);
    }
};

template <LogicalType type>
CreateIndexDecision ZoneMapIndexQualityJudgerImpl<type>::make_decision() const {
    // If not enough sampled pages, return Unknown
    if (_page_zone_maps.size() < static_cast<size_t>(_sample_pages)) {
        return CreateIndexDecision::Unknown;
    }

    std::vector<ZoneMapWrapper<type>> parsed_zonemap;
    parsed_zonemap.reserve(_page_zone_maps.size());
    for (auto& zonemap : _page_zone_maps) {
        parsed_zonemap.emplace_back(zonemap);
    }

    double total_overlap = 0.0;
    for (size_t i = 0; i < parsed_zonemap.size(); ++i) {
        for (size_t j = i + 1; j < parsed_zonemap.size(); ++j) {
            if (parsed_zonemap[i].is_overlap_with(parsed_zonemap[j])) {
                total_overlap += 1.0;
            }
        }
    }
    double overlap_ratio = total_overlap / (parsed_zonemap.size() * (parsed_zonemap.size() - 1) / 2.0);
    // If overlap ratio is less than or equal to threshold, it's a good index
    if (overlap_ratio <= _overlap_threshold) {
        return CreateIndexDecision::Good;
    } else {
        return CreateIndexDecision::Bad;
    }
}

} // namespace starrocks
