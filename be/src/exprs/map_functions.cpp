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

#include "exprs/map_functions.h"

#include "column/array_column.h"
#include "column/map_column.h"
#include "common/logging.h"

namespace starrocks {

// Used to construct a Map type value from keys and values. Input keys and values are in the
// format of Array type.
// For example,
//  map([1, 2], [3, 4]) will generate a map which value is {1=3,2=4}
StatusOr<ColumnPtr> MapFunctions::map_from_arrays(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(2, columns.size());
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto keys_column = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);
    const NullColumn* keys_null = nullptr;
    const ArrayColumn* keys_data = nullptr;
    if (keys_column->is_nullable()) {
        auto keys = down_cast<const NullableColumn*>(keys_column.get());
        keys_null = keys->null_column_raw_ptr();
        keys_data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(keys));
    } else {
        keys_data = down_cast<const ArrayColumn*>(keys_column.get());
    }

    auto values_column = ColumnHelper::unpack_and_duplicate_const_column(columns[1]->size(), columns[1]);
    const NullColumn* values_null = nullptr;
    const ArrayColumn* values_data = nullptr;
    if (values_column->is_nullable()) {
        auto values = down_cast<const NullableColumn*>(values_column.get());
        values_null = values->null_column_raw_ptr();
        values_data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(values));
    } else {
        values_data = down_cast<const ArrayColumn*>(values_column.get());
    }

    auto& keys_offsets = keys_data->offsets().get_data();
    auto& values_offsets = values_data->offsets().get_data();
    auto num_rows = keys_data->size();
    if (!keys_column->has_null() && !values_column->has_null()) {
        size_t num_equals = 0;
        // NOTE: only need to check the accumulated offset of each element
        for (int i = 1; i <= num_rows; ++i) {
            num_equals += (keys_offsets[i] == values_offsets[i]);
        }
        if (num_equals != num_rows) {
            return Status::InvalidArgument("Key and value arrays must be the same length");
        }
        auto copied_key_elements = keys_data->elements().clone();
        auto copied_value_elements = values_data->elements().clone();
        auto copied_offsets = keys_data->offsets().clone();
        auto map_column = MapColumn::create(std::move(copied_key_elements), std::move(copied_value_elements),
                                            UInt32Column::static_pointer_cast(std::move(copied_offsets)));
        map_column->remove_duplicated_keys();
        return map_column;
    } else {
        // build the null column
        NullColumn::MutablePtr null_column;
        if (keys_null != nullptr) {
            if (values_null != nullptr) {
                null_column = NullColumn::static_pointer_cast(keys_null->clone());
                ColumnHelper::or_two_filters(num_rows, null_column->get_data().data(),
                                             values_null->immutable_data().data());
            } else {
                null_column = NullColumn::static_pointer_cast(keys_null->clone());
            }
        } else {
            null_column = NullColumn::static_pointer_cast(values_null->clone());
        }
        // check and construct offset column
        auto& null_bits = null_column->get_data();
        uint32_t offset = 0;
        UInt32Column::MutablePtr map_offsets_column = UInt32Column::create();
        for (int i = 0; i < num_rows; ++i) {
            map_offsets_column->append(offset);
            if (!null_bits[i]) {
                auto num_elements = keys_data->get_element_size(i);
                if (num_elements != values_data->get_element_size(i)) {
                    return Status::InvalidArgument("Key and value arrays must be the same length");
                }
                offset += num_elements;
            }
        }
        map_offsets_column->append(offset);
        // copy key and value elements
        auto map_key_elements = keys_data->elements().clone_empty();
        auto map_value_elements = values_data->elements().clone_empty();
        int row = 0;
        while (row < num_rows) {
            // skip continuous nulls;
            while (row < num_rows && null_bits[row]) {
                row++;
            }
            uint32_t prev_row = row;
            while (row < num_rows && !null_bits[row]) {
                row++;
            }
            if (row > prev_row) {
                map_key_elements->append(keys_data->elements(), keys_offsets[prev_row],
                                         keys_offsets[row] - keys_offsets[prev_row]);
                map_value_elements->append(values_data->elements(), values_offsets[prev_row],
                                           values_offsets[row] - values_offsets[prev_row]);
            }
        }
        auto map_column = MapColumn::create(std::move(map_key_elements), std::move(map_value_elements),
                                            std::move(map_offsets_column));
        map_column->remove_duplicated_keys();
        return NullableColumn::create(std::move(map_column), std::move(null_column));
    }
}

// map_from_entries(array<struct<k, v>>) -> map<k, v>
// Builds the same map as map_from_arrays(the keys of the entries, the values of the entries): a NULL key is kept
// and a duplicated key keeps its last value. A NULL array gives NULL; a NULL entry has no key and is an error.
// Example: map_from_entries([row(1, 'a'), row(2, 'b')]) -> {1:"a",2:"b"}
StatusOr<ColumnPtr> MapFunctions::map_from_entries(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(1, columns.size());
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto arg0 = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);
    const auto* array = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(arg0.get()));
    const size_t num_rows = array->size();
    const auto& array_offsets = array->offsets().immutable_data();
    const uint8_t* row_nulls = nullptr;
    if (arg0->has_null()) {
        row_nulls = down_cast<const NullableColumn*>(arg0.get())->immutable_null_column_data().data();
    }

    const Column& elements = array->elements();
    if (elements.has_null()) {
        const auto entry_nulls = down_cast<const NullableColumn&>(elements).immutable_null_column_data();
        for (size_t row = 0; row < num_rows; ++row) {
            if (row_nulls != nullptr && row_nulls[row]) {
                continue;
            }
            for (uint32_t i = array_offsets[row]; i < array_offsets[row + 1]; ++i) {
                if (entry_nulls[i]) {
                    return Status::InvalidArgument("map_from_entries does not accept a NULL entry");
                }
            }
        }
    }
    const Column* entries = ColumnHelper::get_data_column(&elements);
    const Column* entry_keys = &elements;
    const Column* entry_values = &elements;
    if (entries->is_struct()) {
        DCHECK_EQ(2, down_cast<const StructColumn*>(entries)->fields_size());
        entry_keys = down_cast<const StructColumn*>(entries)->field_column_raw_ptr(0);
        entry_values = down_cast<const StructColumn*>(entries)->field_column_raw_ptr(1);
    } else {
        // An array of the NULL type, such as [], has no entry fields. Its NULL entries are rejected above, so its
        // non-NULL rows are empty, and its elements serve as the empty keys and values of the NULL-typed map.
    }

    // Copy the entries of the non-NULL rows, a run of consecutive rows at a time.
    auto map_keys = entry_keys->clone_empty();
    auto map_values = entry_values->clone_empty();
    auto map_offsets = UInt32Column::create();
    map_offsets->reserve(num_rows + 1);
    map_offsets->append(0);
    uint32_t map_size = 0;
    size_t row = 0;
    while (row < num_rows) {
        const size_t run_begin = row;
        while (row < num_rows && (row_nulls == nullptr || !row_nulls[row])) {
            map_size += array_offsets[row + 1] - array_offsets[row];
            map_offsets->append(map_size);
            ++row;
        }
        if (row > run_begin) {
            const uint32_t from = array_offsets[run_begin];
            const uint32_t count = array_offsets[row] - from;
            map_keys->append(*entry_keys, from, count);
            map_values->append(*entry_values, from, count);
        }
        while (row < num_rows && row_nulls != nullptr && row_nulls[row]) {
            map_offsets->append(map_size);
            ++row;
        }
    }

    auto map_column = MapColumn::create(std::move(map_keys), std::move(map_values), std::move(map_offsets));
    map_column->remove_duplicated_keys();
    if (row_nulls == nullptr) {
        return map_column;
    }
    auto null_column = NullColumn::static_pointer_cast(
            down_cast<const NullableColumn*>(arg0.get())->null_column_raw_ptr()->clone());
    return NullableColumn::create(std::move(map_column), std::move(null_column));
}

StatusOr<ColumnPtr> MapFunctions::map_size(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(1, columns.size());
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto arg0 = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);
    const size_t num_rows = arg0->size();
    const auto* col_map = down_cast<const MapColumn*>(ColumnHelper::get_data_column(arg0.get()));
    auto col_result = Int32Column::create();
    raw::make_room(&col_result->get_data(), num_rows);
    DCHECK_EQ(num_rows, col_result->size());

    const uint32_t* offsets = col_map->offsets().immutable_data().data();

    int32_t* p = col_result->get_data().data();
    for (size_t i = 0; i < num_rows; i++) {
        p[i] = offsets[i + 1] - offsets[i];
    }

    if (arg0->has_null()) {
        auto null_column = NullColumn::static_pointer_cast(
                Column::mutate(down_cast<const NullableColumn*>(arg0.get())->null_column()));
        return NullableColumn::create(std::move(col_result), std::move(null_column));
    } else {
        return col_result;
    }
}

StatusOr<ColumnPtr> MapFunctions::map_keys(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(1, columns.size());
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto arg0 = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);
    const auto* col_map = down_cast<const MapColumn*>(ColumnHelper::get_data_column(arg0.get()));
    const auto& map_keys = col_map->keys_column();
    auto map_keys_array = ArrayColumn::create(std::move(*map_keys).mutate(),
                                              UInt32Column::static_pointer_cast(col_map->offsets_column()->clone()));

    if (arg0->has_null()) {
        return NullableColumn::create(
                std::move(map_keys_array),
                NullColumn::static_pointer_cast(down_cast<const NullableColumn*>(arg0.get())->null_column()->clone()));
    } else {
        return map_keys_array;
    }
}

StatusOr<ColumnPtr> MapFunctions::map_values(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(1, columns.size());
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto arg0 = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);

    const auto* col_map = down_cast<const MapColumn*>(ColumnHelper::get_data_column(arg0.get()));
    const auto& map_values = col_map->values_column();
    auto map_values_array = ArrayColumn::create(std::move(*map_values).mutate(),
                                                UInt32Column::static_pointer_cast(col_map->offsets_column()->clone()));

    if (arg0->has_null()) {
        return NullableColumn::create(
                std::move(map_values_array),
                NullColumn::static_pointer_cast(down_cast<const NullableColumn*>(arg0.get())->null_column()->clone()));
    } else {
        return map_values_array;
    }
}

// map_entries(map) -> array<struct<key, value>>
// Converts all key-value pairs in a MAP to ARRAY<STRUCT<K, V>>
// Example: map_entries(map{1:'a', 2:'b'}) -> [{1,'a'}, {2,'b'}]
StatusOr<ColumnPtr> MapFunctions::map_entries(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(1, columns.size());
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto arg0 = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);
    const auto* col_map = down_cast<const MapColumn*>(ColumnHelper::get_data_column(arg0.get()));

    // Get keys and values from the map
    const auto& map_keys = col_map->keys_column();
    const auto& map_values = col_map->values_column();

    // Construct StructColumn with two fields: key and value
    Columns struct_fields;
    struct_fields.emplace_back(std::move(*map_keys).mutate());
    struct_fields.emplace_back(std::move(*map_values).mutate());

    // Provide field names to avoid anonymous struct check failure
    std::vector<std::string> field_names = {"key", "value"};
    auto struct_column = StructColumn::create(struct_fields, std::move(field_names));

    auto null_column = NullColumn::create(struct_column->size(), 0);
    auto nullable_struct = NullableColumn::create(std::move(struct_column), std::move(null_column));
    auto result_array = ArrayColumn::create(std::move(nullable_struct),
                                            UInt32Column::static_pointer_cast(col_map->offsets_column()->clone()));

    if (arg0->has_null()) {
        return NullableColumn::create(
                std::move(result_array),
                NullColumn::static_pointer_cast(down_cast<const NullableColumn*>(arg0.get())->null_column()->clone()));
    } else {
        return result_array;
    }
}

// by design map_filter(map, bool_array), if bool_array is null, return an empty map. We do not return null, as
// it will change the null property of return results which keeps the same with the first argument map.
StatusOr<ColumnPtr> MapFunctions::map_filter(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(2, columns.size());
    if (columns[0]->only_null()) {
        return columns[0];
    }

    size_t chunk_size = columns[0]->size();
    const ColumnPtr src_column = ColumnHelper::unpack_and_duplicate_const_column(chunk_size, columns[0]);
    MutableColumnPtr dest_column = src_column->clone_empty();
    if (columns[1]->only_null()) { // return empty map for non-null map by design, keep the same null with src.
        Column* data_column_ptr = dest_column.get();
        if (dest_column->is_nullable()) {
            // set null from src
            auto* dest_nullable_column = down_cast<NullableColumn*>(data_column_ptr);
            auto* src_nullable_column = down_cast<const NullableColumn*>(src_column.get());
            const auto& src_nulldata = src_nullable_column->immutable_null_column_data();
            dest_nullable_column->null_column_raw_ptr()->get_data().assign(src_nulldata.begin(), src_nulldata.end());
            dest_nullable_column->set_has_null(src_nullable_column->has_null());

            data_column_ptr = dest_nullable_column->data_column_raw_ptr();
        }
        data_column_ptr->append_default(chunk_size);
        return dest_column;
    }

    ColumnPtr bool_column = ColumnHelper::unpack_and_duplicate_const_column(chunk_size, columns[1]);

    if (src_column->is_nullable()) {
        const auto* src_nullable_column = down_cast<const NullableColumn*>(src_column.get());
        const auto& src_data_column = src_nullable_column->data_column();
        const auto& src_null_column = src_nullable_column->null_column();

        auto* dest_nullable_column = down_cast<NullableColumn*>(dest_column.get());
        auto* dest_null_column = dest_nullable_column->null_column_raw_ptr();
        auto* dest_data_column = dest_nullable_column->data_column_raw_ptr();

        if (src_column->has_null()) {
            const auto& src_null_data = src_null_column->immutable_data();
            dest_null_column->get_data().assign(src_null_data.begin(), src_null_data.end());
        } else {
            dest_null_column->get_data().resize(chunk_size, 0);
        }
        dest_nullable_column->set_has_null(src_nullable_column->has_null());

        _filter_map_items(down_cast<const MapColumn*>(src_data_column.get()), bool_column,
                          down_cast<MapColumn*>(dest_data_column), dest_null_column);
    } else {
        _filter_map_items(down_cast<const MapColumn*>(src_column.get()), bool_column,
                          down_cast<MapColumn*>(dest_column.get()), nullptr);
    }
    return dest_column;
}

void MapFunctions::_filter_map_items(const MapColumn* src_column, const ColumnPtr& raw_filter, MapColumn* dest_column,
                                     NullColumn* dest_null_map) {
    const ArrayColumn* filter;
    const NullColumn* filter_null_map = nullptr;
    auto* dest_offsets_col = dest_column->offsets_column_raw_ptr();
    auto& dest_offsets = dest_offsets_col->get_data();

    if (raw_filter->is_nullable()) {
        const auto* nullable_column = down_cast<const NullableColumn*>(raw_filter.get());
        filter = down_cast<const ArrayColumn*>(nullable_column->data_column().get());
        filter_null_map = nullable_column->null_column_raw_ptr();
    } else {
        filter = down_cast<const ArrayColumn*>(raw_filter.get());
    }
    // The loop below runs once per map entry, so everything that does not depend on the entry is
    // resolved here: the offsets buffers, and the filter's elements. The filter is ARRAY<BOOLEAN>,
    // so its elements are a one-byte column, optionally nullable - reading them through raw pointers
    // lifts two virtual calls and a Datum out of the inner loop.
    const size_t num_rows = src_column->size();
    const uint32_t* src_offsets = src_column->offsets().immutable_data().data();
    const uint32_t* filter_offsets = filter->offsets().immutable_data().data();
    const uint8_t* dest_nulls = dest_null_map == nullptr ? nullptr : dest_null_map->get_data().data();
    const uint8_t* filter_nulls = filter_null_map == nullptr ? nullptr : filter_null_map->immutable_data().data();

    const Column& generic_elements = filter->elements();
    const Column* filter_elements = &generic_elements;
    const uint8_t* elem_nulls = nullptr;
    if (filter_elements->is_nullable()) {
        const auto* nullable_elements = down_cast<const NullableColumn*>(filter_elements);
        if (nullable_elements->has_null()) {
            elem_nulls = nullable_elements->immutable_null_column_data().data();
        }
        filter_elements = nullable_elements->data_column().get();
    }
    // BOOLEAN is UInt8Column; accept Int8Column too, the zero/non-zero test is the same either way.
    const uint8_t* elem_data = nullptr;
    if (const auto* u8 = dynamic_cast<const UInt8Column*>(filter_elements); u8 != nullptr) {
        elem_data = u8->immutable_data().data();
    } else if (const auto* i8 = dynamic_cast<const Int8Column*>(filter_elements); i8 != nullptr) {
        elem_data = reinterpret_cast<const uint8_t*>(i8->immutable_data().data());
    }

    // Reserve for the common case without letting a wide chunk turn into a large speculative
    // allocation: a predicate that rejects nearly everything would otherwise pay four bytes per
    // input entry for a result that keeps none. The buffer still grows on demand past the cap.
    constexpr size_t kIndexReserveCap = 16 * 1024; // 64 KiB of indexes
    Buffer<uint32_t> indexes;
    indexes.reserve(std::min<size_t>(src_offsets[num_rows] - src_offsets[0], kIndexReserveCap));
    dest_offsets.reserve(dest_offsets.size() + num_rows);

    // only keep the elements whose filter is not null and not 0.
    auto scan = [&](auto keep) {
        for (size_t i = 0; i < num_rows; ++i) {
            if (dest_nulls == nullptr || !dest_nulls[i]) {         // dest_null_map[i] is not null
                if (filter_nulls == nullptr || !filter_nulls[i]) { // filter_null_map[i] is not null
                    size_t elem_size = 0;
                    size_t filter_elem_id = filter_offsets[i];
                    const size_t filter_elem_limit = filter_offsets[i + 1];
                    for (size_t src_elem_id = src_offsets[i]; src_elem_id < src_offsets[i + 1];
                         ++filter_elem_id, ++src_elem_id) {
                        // only keep the valid elements
                        if (filter_elem_id < filter_elem_limit && keep(filter_elem_id)) {
                            indexes.emplace_back(src_elem_id);
                            ++elem_size;
                        }
                    }
                    dest_offsets.emplace_back(dest_offsets.back() + elem_size);
                } else { // filter_null_map[i] is null, empty the map by design[, alternatively keep all elements]
                    dest_offsets.emplace_back(dest_offsets.back());
                }
            } else { // dest_null_map[i] is null
                dest_offsets.emplace_back(dest_offsets.back());
            }
        }
    };
    if (elem_data != nullptr) {
        scan([&](size_t id) { return (elem_nulls == nullptr || !elem_nulls[id]) && elem_data[id] != 0; });
    } else { // the filter's elements are not a plain 1-byte column - fall back to the generic accessors.
        scan([&](size_t id) { return !generic_elements.is_null(id) && generic_elements.get(id).get_int8() != 0; });
    }
    dest_column->keys_column_raw_ptr()->append_selective(src_column->keys(), indexes);
    dest_column->values_column_raw_ptr()->append_selective(src_column->values(), indexes);
}

StatusOr<ColumnPtr> MapFunctions::distinct_map_keys(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(columns.size(), 1);
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto arg0 = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);

    const auto* col_map = down_cast<const MapColumn*>(ColumnHelper::get_data_column(arg0.get()));
    const auto& keys = col_map->keys_column();
    const auto& offsets = col_map->offsets_column();

    // recursively distinct values
    auto values = col_map->values_column();
    if (values->is_map()) {
        const Columns map_values = {std::move(values)};
        ASSIGN_OR_RETURN(values, distinct_map_keys(context, map_values));
    }

    Filter filter(keys->size(), 1);
    // compute hash for all keys
    auto hash = std::make_unique<uint32_t[]>(keys->size());
    memset(hash.get(), 0, keys->size() * sizeof(uint32_t));
    keys->fnv_hash(hash.get(), 0, keys->size());

    bool has_duplicated_keys = false;
    size_t size = col_map->size();
    UInt32Column::MutablePtr new_offsets = UInt32Column::create();
    new_offsets->reserve(size + 1);
    auto& offsets_vec = new_offsets->get_data();
    offsets_vec.push_back(0);

    const auto& offsets_data = offsets->immutable_data();

    uint32_t new_offset = 0;
    for (auto i = 0; i < size; ++i) {
        for (auto j = offsets_data[i]; j < offsets_data[i + 1]; ++j) {
            for (auto k = j + 1; k < offsets_data[i + 1]; ++k) {
                if (hash[j] == hash[k] && keys->equals(j, *keys, k)) {
                    filter[j] = 0;
                    has_duplicated_keys = true;
                    break;
                }
            }
            new_offset += filter[j];
        }
        offsets_vec.push_back(new_offset);
    }
    MutableColumnPtr new_keys, new_values;
    if (has_duplicated_keys) {
        new_keys = keys->clone_empty();
        new_values = values->clone_empty();
        int start = 0, i = 0;
        for (; i <= filter.size(); ++i) {
            if (i == filter.size() || !filter.data()[i]) {
                if (i > start) {
                    new_keys->append(*keys, start, i - start);
                    new_values->append(*values, start, i - start);
                }
                start = i + 1;
            }
        }
    } else { // avoid changing original map column
        new_keys = std::move(*keys).mutate();
        new_values = std::move(*values).mutate();
    }
    auto map = MapColumn::create(std::move(new_keys), std::move(new_values), std::move(new_offsets));
    if (arg0->has_null()) {
        return NullableColumn::create(
                std::move(map),
                NullColumn::static_pointer_cast(down_cast<const NullableColumn*>(arg0.get())->null_column()->clone()));
    }
    return map;
}

static inline std::tuple<NullColumn::Ptr, const Column*, const Column*, const UInt32Column*> unpack_map_column(
        const ColumnPtr& input) {
    NullColumn::Ptr map_null = nullptr;
    const MapColumn* map_col = nullptr;

    auto map = ColumnHelper::unpack_and_duplicate_const_column(input->size(), input);
    if (map->is_nullable()) {
        auto nullable = down_cast<const NullableColumn*>(map.get());
        map_col = down_cast<const MapColumn*>(nullable->data_column().get());
        map_null = NullColumn::static_pointer_cast(std::move(*nullable->null_column()).mutate());
    } else {
        map_null = NullColumn::create(input->size(), 0);
        map_col = down_cast<const MapColumn*>(map.get());
    }

    return {std::move(map_null), map_col->keys_column().get(), map_col->values_column().get(), &map_col->offsets()};
}

// return nullable map
StatusOr<ColumnPtr> MapFunctions::map_concat(FunctionContext* context, const Columns& columns) {
    DCHECK_GT(columns.size(), 0);
    Columns not_null_columns;
    auto chunk_size = columns[0]->size();

    // remove null columns
    for (auto& col : columns) {
        if (col->only_null()) {
            continue;
        }
        ColumnPtr src_column = col;
        if (col->is_constant()) {
            src_column = ColumnHelper::unpack_and_duplicate_const_column(chunk_size, col);
        }
        not_null_columns.emplace_back(std::move(src_column));
    }
    if (not_null_columns.empty()) {
        return ColumnHelper::create_const_null_column(chunk_size);
    } else if (not_null_columns.size() == 1) {
        return ColumnHelper::cast_to_nullable_column((std::move(*not_null_columns[0])).mutate());
    }

    ssize_t columns_num = not_null_columns.size();
    std::unique_ptr<uint32_t[]> hash_values[columns_num];
    NullColumn::Ptr all_nulls[columns_num];
    ColumnPtr all_keys[columns_num];
    ColumnPtr all_values[columns_num];
    UInt32Column::Ptr all_offsets[columns_num];

    // compute hash values for all keys
    for (auto i = 0; i < columns_num; ++i) {
        auto [null, keys, values, offsets] = unpack_map_column(not_null_columns[i]);
        auto hash = std::make_unique<uint32_t[]>(keys->size());
        memset(hash.get(), 0, keys->size() * sizeof(uint32_t));
        keys->fnv_hash(hash.get(), 0, keys->size());
        hash_values[i] = std::move(hash);
        all_nulls[i] = std::move(null);
        all_keys[i] = keys;
        all_values[i] = values;
        all_offsets[i] = offsets;
    }
    // create dest
    auto dest_null = all_nulls[0]->clone_empty();
    auto dest_keys = all_keys[0]->clone_empty();
    auto dest_values = all_values[0]->clone_empty();
    auto dest_offsets = UInt32Column::create();
    dest_offsets->reserve(all_offsets[0]->size());
    dest_offsets->append(0);

    phmap::flat_hash_set<uint32_t> sets;
    bool tmp_all_null = true;
    dest_null->reserve(chunk_size);
    size_t tmp_map_size = 0;
    size_t eq_start = 0;
    std::vector<uint32_t> row_hash;
    for (auto row_idx = 0; row_idx < chunk_size; ++row_idx) {
        sets.clear();
        tmp_all_null = true;
        eq_start = dest_keys->size();
        row_hash.clear();
        // reversed order to keep the last value for identical keys.
        for (auto col_idx = columns_num - 1; col_idx >= 0; col_idx--) {
            if (all_nulls[col_idx]->get_data()[row_idx]) { // skip null map
                continue;
            }
            tmp_all_null = false;
            size_t unique_start = all_offsets[col_idx]->immutable_data()[row_idx];
            size_t off_idx = unique_start;
            // suppose the keys in each map are unique.
            auto eq_end = dest_keys->size();
            for (; off_idx < all_offsets[col_idx]->immutable_data()[row_idx + 1]; ++off_idx) {
                if (sets.contains(hash_values[col_idx].get()[off_idx])) {
                    auto eq_idx = eq_start;
                    for (; eq_idx < eq_end; ++eq_idx) { // check identical keys at the current row
                        if ((row_hash[eq_idx - eq_start] == hash_values[col_idx].get()[off_idx]) &&
                            dest_keys->equals(eq_idx, *all_keys[col_idx], off_idx)) {
                            break;
                        }
                    }
                    if (eq_idx < eq_end) {            // actually duplicated
                        if (off_idx > unique_start) { // continuous copy
                            dest_keys->append(*all_keys[col_idx], unique_start, off_idx - unique_start);
                            dest_values->append(*all_values[col_idx], unique_start, off_idx - unique_start);
                        }
                        unique_start = off_idx + 1;
                        continue;
                    }
                }
                ++tmp_map_size;
                sets.insert(hash_values[col_idx].get()[off_idx]);
                row_hash.emplace_back(hash_values[col_idx].get()[off_idx]);
            }
            if (off_idx > unique_start) { // continuous copy
                dest_keys->append(*all_keys[col_idx], unique_start, off_idx - unique_start);
                dest_values->append(*all_values[col_idx], unique_start, off_idx - unique_start);
            }
            if (UNLIKELY(tmp_map_size != dest_keys->size())) {
                return Status::RuntimeError(fmt::format("map size error, map_size {} != key column's size {}.",
                                                        tmp_map_size, dest_keys->size()));
            }
        }
        dest_offsets->append(tmp_map_size);
        dest_null->append_datum(tmp_all_null);
    }

    auto map_column = MapColumn::create(std::move(dest_keys), std::move(dest_values),
                                        UInt32Column::static_pointer_cast(std::move(*dest_offsets).mutate()));
    return NullableColumn::create(std::move(map_column), std::move(dest_null));
}

} // namespace starrocks

#include "gen_cpp/opcode/MapFunctions.inc"
