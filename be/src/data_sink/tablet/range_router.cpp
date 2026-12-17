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

#include "data_sink/tablet/range_router.h"

#include <algorithm>
#include <boost/iterator/counting_iterator.hpp>
#include <cstring>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/datum_convert.h"
#include "column/schema.h"
#include "common/statusor.h"
#include "fmt/format.h"
#include "runtime/descriptors.h"
#include "storage/types.h"
#include "types/logical_type.h"

namespace starrocks {

namespace {

// Compares a routed row's CHAR value with a CHAR bound. The bound was parsed with its value cut at the
// first NUL (datum_from_string), so the row value is cut the same way. An empty slice may have no
// buffer behind it, so it never reaches strnlen or memcmp.
int compare_char_row_with_bound(Slice row, Slice bound) {
    row.size = row.size > 0 ? strnlen(row.data, row.size) : 0;
    if (row.size == 0 || bound.size == 0) {
        return row.size == bound.size ? 0 : (row.size < bound.size ? -1 : 1);
    }
    return row.compare(bound);
}

// The order of PartionKeyComparator (storage_primitive/tablet_info.h; keep the NULL handling in sync),
// except that a CHAR column is compared by the row value cut at its first NUL. OlapTableSink pads CHAR
// slots with NULs before the rows are routed, and comparing the padded bytes would put the row
// ("b", 600) after the bound ("b", 632), because "b\0\0\0" > "b" decides before the second column is
// looked at. Used only as the comparator of std::upper_bound, which passes the routed row first and a
// bound second.
struct CharAwareKeyComparator {
    const std::vector<bool>* char_columns;

    bool operator()(const ChunkRow& row, const ChunkRow& bound) const {
        DCHECK_EQ(row.columns->size(), bound.columns->size());
        for (size_t i = 0; i < row.columns->size(); ++i) {
            const Column* lc = (*row.columns)[i].get();
            const Column* rc = (*bound.columns)[i].get();
            const bool is_l_null = lc->is_null(row.index);
            const bool is_r_null = rc->is_null(bound.index);
            int cmp;
            if (is_l_null || is_r_null) {
                cmp = is_l_null && is_r_null ? 0 : (is_l_null ? -1 : 1);
            } else {
                const Column* ldc = ColumnHelper::get_data_column(lc);
                const Column* rdc = ColumnHelper::get_data_column(rc);
                if ((*char_columns)[i]) {
                    DCHECK(ldc->is_binary() && rdc->is_binary());
                    cmp = compare_char_row_with_bound(down_cast<const BinaryColumn*>(ldc)->get_slice(row.index),
                                                      down_cast<const BinaryColumn*>(rdc)->get_slice(bound.index));
                } else {
                    cmp = ldc->compare_at(row.index, bound.index, *rdc, -1);
                }
            }
            if (cmp != 0) {
                return cmp < 0;
            }
        }
        return false;
    }
};

} // namespace

Status RangeRouter::init(const std::vector<TTabletRange>& tablet_ranges, const std::vector<TypeDescriptor>& key_types) {
    const size_t num_columns = key_types.size();
    const size_t num_ranges = tablet_ranges.size();
    if (num_ranges == 0) {
        return Status::InternalError("no tablet ranges for RangeRouter init");
    }
    if (!_upper_boundaries.empty()) {
        DCHECK((_upper_boundaries[0] == nullptr) || (_upper_boundaries[0]->size() + 1 == num_ranges));
        return Status::OK();
    }

    RETURN_IF_ERROR(_validate_range(tablet_ranges, num_columns));

    // Validate that the declared boundary type of each column is compatible with the
    // expected routing-key type. The boundary type is taken from the first concrete
    // lower/upper TVariant for that column.
    for (size_t i = 0; i < num_columns; ++i) {
        for (const auto& range : tablet_ranges) {
            const TVariant* boundary = nullptr;
            if (range.__isset.lower_bound) {
                boundary = &range.lower_bound.values[i];
            } else if (range.__isset.upper_bound) {
                boundary = &range.upper_bound.values[i];
            }
            if (boundary == nullptr || !boundary->__isset.type) {
                continue;
            }
            TypeDescriptor boundary_type = TypeDescriptor::from_thrift(boundary->type);
            // CHAR and VARCHAR share one string domain: StarRocks normalizes CHAR to VARCHAR in
            // expression typing, so a CHAR sort key surfaces here as a VARCHAR routing key while the
            // tablet-range boundary keeps its declared CHAR type. Accept a CHAR/VARCHAR pairing instead
            // of rejecting it; a column whose boundary type is CHAR is compared by its value cut at the
            // first NUL (see CharAwareKeyComparator).
            if (boundary_type.type != key_types[i].type &&
                !(is_string_type(boundary_type.type) && is_string_type(key_types[i].type))) {
                return Status::InternalError(fmt::format(
                        "routing key type mismatch at column {}: key type {} incompatible with boundary type {}", i,
                        key_types[i].debug_string(), boundary_type.debug_string()));
            }
            break;
        }
    }

    _upper_boundaries.resize(num_columns);
    for (size_t i = 0; i < num_ranges - 1; ++i) {
        _upper_boundaries_slice.emplace_back(&_upper_boundaries, i);
    }

    // (-inf, +inf) range, fast return
    if (num_ranges == 1) {
        return Status::OK();
    }

    // Infer TypeDescriptor for each range-distributed column from tablet ranges.
    // Caller should guarantee that for every column for range distribution, at least one
    // tablet range provides a concrete type information for lower bound or upper bound.
    std::vector<std::unique_ptr<TypeDescriptor>> type_descs(num_columns);
    for (size_t i = 0; i < num_columns; ++i) {
        for (const auto& tablet_range : tablet_ranges) {
            const TTuple* lower = tablet_range.__isset.lower_bound ? &tablet_range.lower_bound : nullptr;
            const TTuple* upper = tablet_range.__isset.upper_bound ? &tablet_range.upper_bound : nullptr;
            DCHECK(lower != nullptr || upper != nullptr);

            if (lower != nullptr) {
                DCHECK(i < lower->values.size());
                type_descs[i] = std::make_unique<TypeDescriptor>(TypeDescriptor::from_thrift(lower->values[i].type));
                break;
            }

            if (upper != nullptr) {
                DCHECK(i < upper->values.size());
                type_descs[i] = std::make_unique<TypeDescriptor>(TypeDescriptor::from_thrift(upper->values[i].type));
                break;
            }
        }
        if (type_descs[i] == nullptr) {
            return Status::InvalidArgument(fmt::format("Missing concrete type for range boundary at index {}", i));
        }
    }

    // The declared boundary type, not the routing key type: a CHAR sort key can reach here as a
    // VARCHAR routing key.
    _char_columns.assign(num_columns, false);
    for (size_t i = 0; i < num_columns; ++i) {
        _char_columns[i] = type_descs[i]->type == TYPE_CHAR;
        _has_char_column = _has_char_column || _char_columns[i];
    }

    auto parse_bound = [&](const TTuple& bound, MutableColumns& boundary_columns) {
        for (size_t i = 0; i < num_columns; ++i) {
            const auto& type_desc = type_descs[i];
            DCHECK(type_desc != nullptr);
            MutableColumnPtr& column = boundary_columns[i];
            if (!column) {
                column = ColumnHelper::create_column(*type_desc, true);
                column->reserve(num_ranges);
            }

            const auto& value = bound.values[i];
            if (value.variant_type == TVariantType::MINIMUM || value.variant_type == TVariantType::MAXIMUM) {
                return Status::InvalidArgument("MINIMUM/MAXIMUM variant is not supported in range bound");
            } else if (value.variant_type == TVariantType::NULL_VALUE) {
                column->append_nulls(1);
            } else if (value.variant_type == TVariantType::NORMAL_VALUE && value.__isset.value) {
                auto type_info = get_type_info(*type_desc);
                Datum datum;
                RETURN_IF_ERROR(datum_from_string(type_info.get(), &datum, value.value, nullptr));
                column->append_datum(datum);
            } else {
                return Status::InternalError("Invalid value in range bound");
            }
        }
        return Status::OK();
    };

    for (size_t range_idx = 0; range_idx < num_ranges - 1; ++range_idx) {
        const auto& tablet_range = tablet_ranges[range_idx];
        RETURN_IF_ERROR(parse_bound(tablet_range.upper_bound, _upper_boundaries));
    }

    return Status::OK();
}

Status RangeRouter::route_chunk_rows(Chunk* chunk, const std::vector<SlotDescriptor*>& slot_descs,
                                     const std::vector<uint16_t>& row_indices,
                                     const std::vector<int64_t>& candidate_dest, std::vector<int64_t>* target_dest) {
    MutableColumns columns(slot_descs.size());
    for (size_t i = 0; i < slot_descs.size(); ++i) {
        columns[i] = chunk->get_column_by_slot_id(slot_descs[i]->id())->as_mutable_ptr();
    }
    return _route_rows(columns, row_indices, candidate_dest, target_dest);
}

Status RangeRouter::route_chunk_rows(const std::vector<ColumnPtr>& key_columns,
                                     const std::vector<uint16_t>& row_indices,
                                     const std::vector<int64_t>& candidate_dest, std::vector<int64_t>* target_dest) {
    MutableColumns columns(key_columns.size());
    for (size_t i = 0; i < key_columns.size(); ++i) {
        columns[i] = key_columns[i]->as_mutable_ptr();
    }
    return _route_rows(columns, row_indices, candidate_dest, target_dest);
}

Status RangeRouter::_route_rows(const MutableColumns& key_columns, const std::vector<uint16_t>& row_indices,
                                const std::vector<int64_t>& candidate_dest, std::vector<int64_t>* target_dest) {
    if (row_indices.empty()) {
        return Status::OK();
    }
    DCHECK(target_dest != nullptr);
    if (_upper_boundaries.empty()) {
        return Status::InternalError("RangeRouter::init() must be called before route_chunk_rows()");
    }
    if (candidate_dest.empty()) {
        return Status::InternalError("no candidate destinations routing range");
    }

    target_dest->clear();
    target_dest->reserve(row_indices.size());
    // (-inf, +inf) range, fast return
    if (_upper_boundaries[0] == nullptr) {
        const int64_t dest = candidate_dest[0];
        target_dest->resize(row_indices.size(), dest);
        return Status::OK();
    }

    ChunkRow cur_check_row(&key_columns, 0);
    for (uint16_t row_idx : row_indices) {
        cur_check_row.index = row_idx;
        size_t t_idx = _find_tablet_index_for_row(cur_check_row);
        if (t_idx >= candidate_dest.size()) {
            return Status::InternalError(fmt::format("tablet index {} out of range for candidate destinations size {}",
                                                     t_idx, candidate_dest.size()));
        }
        target_dest->push_back(candidate_dest[t_idx]);
    }
    return Status::OK();
}

Status RangeRouter::_validate_range(const std::vector<TTabletRange>& tablet_ranges, size_t num_columns) const {
    // 1. check inf or bounds are set
    int lower_inf_count = 0;
    int upper_inf_count = 0;
    for (const auto& range : tablet_ranges) {
        if (!range.__isset.lower_bound) {
            lower_inf_count++;
        } else {
            const auto lower_bound = range.lower_bound;
            RETURN_IF(!lower_bound.__isset.values, Status::InternalError("lower_bound value is required"));
            RETURN_IF(lower_bound.values.size() != num_columns,
                      Status::InternalError("lower_bound value size is not equal to column size"));
        }

        if (!range.__isset.upper_bound) {
            upper_inf_count++;
        } else {
            const auto upper_bound = range.upper_bound;
            RETURN_IF(!upper_bound.__isset.values, Status::InternalError("upper_bound value is required"));
            RETURN_IF(upper_bound.values.size() != num_columns,
                      Status::InternalError("upper_bound value size is not equal to column size"));
        }
    }
    RETURN_IF(lower_inf_count != 1 || upper_inf_count != 1,
              Status::InternalError("lower_inf_count and upper_inf_count must be 1"));
    RETURN_IF(tablet_ranges[0].__isset.lower_bound || tablet_ranges[tablet_ranges.size() - 1].__isset.upper_bound,
              Status::InternalError("-inf/inf range must be set for the first and last tablet range"));

    // 2. check if full range is covered by the tablet ranges and that adjacent
    //    boundaries are type-consistent and value-equal.
    auto variant_equal = [](const TVariant& a, const TVariant& b) -> StatusOr<bool> {
        if (a.variant_type == TVariantType::NULL_VALUE || b.variant_type == TVariantType::NULL_VALUE) {
            return a.variant_type == b.variant_type;
        }
        if (a.__isset.value && b.__isset.value) {
            return a.value == b.value;
        }
        return Status::InternalError("Invalid variant for range validation");
    };

    for (size_t i = 1; i < tablet_ranges.size(); ++i) {
        const auto& prev = tablet_ranges[i - 1];
        const auto& curr = tablet_ranges[i];
        DCHECK(prev.__isset.upper_bound);
        DCHECK(curr.__isset.lower_bound);
        const bool prev_upper_inclusive = prev.upper_bound_included;
        const bool curr_lower_inclusive = curr.lower_bound_included;

        // overlapping or has gap in the boundary
        if ((!prev_upper_inclusive && !curr_lower_inclusive) || (prev_upper_inclusive && curr_lower_inclusive)) {
            return Status::InternalError(
                    "adjacent ranges are overlapping / not complementary for the inclusive/exclusive bound");
        }

        if (prev_upper_inclusive && !curr_lower_inclusive) {
            return Status::InternalError(
                    "Invalid range: previous upper bound is inclusive but current lower bound is exclusive");
        }

        // Compare whether adjacent upper and lower bounds are type-compatible
        // and equal in value for every column.
        for (size_t col = 0; col < num_columns; ++col) {
            const auto& prev_var = prev.upper_bound.values[col];
            const auto& curr_var = curr.lower_bound.values[col];

            // Type information must be present and identical.
            if (!prev_var.__isset.type || !curr_var.__isset.type) {
                return Status::InternalError("TVariant.type is required for range validation");
            }
            if (!(prev_var.type == curr_var.type)) {
                return Status::InternalError(
                        fmt::format("Type mismatch at column {} between range[{}] and range[{}]", col, i - 1, i));
            }

            // Then compare the encoded values.
            ASSIGN_OR_RETURN(auto eq, variant_equal(prev_var, curr_var));
            if (!eq) {
                return Status::InternalError(fmt::format("Range[{}] != range[{}] at column {}", i - 1, i, col));
            }
        }
    }
    return Status::OK();
}

size_t RangeRouter::_find_tablet_index_for_row(const ChunkRow& check_row) const {
    DCHECK(!_upper_boundaries.empty());
    DCHECK(_upper_boundaries[0] != nullptr);
    if (_has_char_column) {
        return std::upper_bound(_upper_boundaries_slice.begin(), _upper_boundaries_slice.end(), check_row,
                                CharAwareKeyComparator{&_char_columns}) -
               _upper_boundaries_slice.begin();
    }
    return std::upper_bound(_upper_boundaries_slice.begin(), _upper_boundaries_slice.end(), check_row,
                            PartionKeyComparator()) -
           _upper_boundaries_slice.begin();
}

} // namespace starrocks
