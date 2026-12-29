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

#include "common/object_pool.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/unread_column.h"
#include "storage/types.h"
#include "storage_primitive/zone_map_detail.h"
#include "types/datum.h"

namespace starrocks {

class ColumnAccessPath;
class TypeInfo;
using TypeInfoPtr = std::shared_ptr<TypeInfo>;

// This iterator is used to read default value column
class DefaultValueColumnIterator final : public ColumnIterator {
public:
    DefaultValueColumnIterator(bool has_default_value, std::string default_value, bool is_nullable,
                               TypeInfoPtr type_info, size_t schema_length, ordinal_t num_rows,
                               const ColumnAccessPath* path = nullptr)
            : _has_default_value(has_default_value),
              _default_value(std::move(default_value)),
              _is_nullable(is_nullable),
              _type_info(std::move(type_info)),
              _schema_length(schema_length),
              _pool(),
              _num_rows(num_rows),
              _path(path) {}

    ~DefaultValueColumnIterator() override {
        // For complex types (ARRAY/MAP/STRUCT), a Datum is placement-new'd into _mem_value.
        // MemPool only frees raw memory without calling destructors, so we must explicitly
        // destroy the Datum to avoid leaking its internal heap-allocated containers.
        if (_mem_value != nullptr && _type_info != nullptr && !_is_default_value_null) {
            auto type = _type_info->type();
            if (type == TYPE_ARRAY || type == TYPE_MAP || type == TYPE_STRUCT) {
                reinterpret_cast<Datum*>(_mem_value)->~Datum();
            }
        }
    }

    bool only_nulls() const override { return _is_default_value_null; }

    Status null_count(size_t* count) override {
        *count = _is_default_value_null ? _num_rows : 0;
        _current_rowid = _num_rows;
        return Status::OK();
    }

    Status init(const ColumnIteratorOptions& opts) override;

    Status seek_to_first() override {
        _current_rowid = 0;
        return Status::OK();
    }

    Status seek_to_ordinal(ordinal_t ord_idx) override {
        _current_rowid = ord_idx;
        return Status::OK();
    }

    Status next_batch(size_t* n, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    ordinal_t get_current_ordinal() const override { return _current_rowid; }

    ordinal_t num_rows() const override { return _num_rows; }

    Status get_row_ranges_by_zone_map(const std::vector<const ColumnPredicate*>& predicates,
                                      const ColumnPredicate* del_predicate, SparseRange<>* row_ranges,
                                      CompoundNodeType pred_relation, const Range<>* src_range = nullptr) override;

    bool all_page_dict_encoded() const override { return false; }

    int dict_lookup(const Slice& word) override { return -1; }

    Status next_dict_codes(size_t* n, Column* dst) override {
        return Status::NotSupported("DefaultValueColumnIterator does not support");
    }

    Status decode_dict_codes(const int32_t* codes, size_t size, Column* words) override {
        return Status::NotSupported("DefaultValueColumnIterator does not support");
    }

    Status fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values) override;

    StatusOr<std::vector<std::pair<int64_t, int64_t>>> get_io_range_vec(const SparseRange<>& range,
                                                                        Column* dst) override {
        return std::vector<std::pair<int64_t, int64_t>>();
    }

private:
    // Builds the synthetic zone map that describes this iterator's constant output: every row of a
    // column that is physically absent from the segment carries the same value, so the zone map
    // degenerates to min == max (or to "all NULL"). Returns false when no sound zone map can be
    // built, in which case the caller must fall back to the legacy conservative behaviour.
    bool _build_constant_zone_map(ZoneMapDetail* detail) const;

    void _append_part_of_value(size_t n, Column* dst);

    // True when |pred| reads a zone-map Datum through exactly this column's storage type.
    bool _predicate_type_matches(const ColumnPredicate* pred) const;

    bool _has_default_value;
    std::string _default_value;
    bool _is_nullable;
    TypeInfoPtr _type_info;
    size_t _schema_length;
    bool _is_default_value_null{false};
    size_t _type_size{0};
    void* _mem_value = nullptr;
    MemPool _pool;
    // Owns the JsonValues that the Datum of a complex default value points at.
    ObjectPool _json_values;

    // current rowid
    ordinal_t _current_rowid = 0;
    ordinal_t _num_rows = 0;
    bool _may_contain_deleted_row = false;

    // Optional: used when scan prunes subfields (e.g. only read /struct_col/subfield).
    // For missing columns filled by default value, we need this to project STRUCT default datums
    // to match the pruned column shape.
    const ColumnAccessPath* _path = nullptr;
    // Whether |_path| reads only part of an ARRAY or MAP value, and which parts of a MAP it reads.
    bool _reads_part_of_value = false;
    MapAccess _map_access;
};

} // namespace starrocks
