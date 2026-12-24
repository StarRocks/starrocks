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

#include <algorithm>
#include <vector>

#include "base/string/utf8.h"
#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/map_column.h"
#include "exprs/function_context.h"
#include "exprs/string_functions.h"

namespace starrocks {

/**
* @param: [string, delimiter, map_delimiter]
* @paramType: [BinaryColumn, BinaryColumn, BinaryColumn]
* @return: MapColumn map<string,string>
*/
StatusOr<ColumnPtr> StringFunctions::str_to_map(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(columns.size(), 3);
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    // split first
    Columns split_columns{columns[0], columns[1]};
    ASSIGN_OR_RETURN(auto splited, StringFunctions::split(context, split_columns));

    Columns splited_columns{splited, columns[2]};
    return str_to_map_v1(context, splited_columns);
}

Status StringFunctions::str_to_map_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    return StringFunctions::split_prepare(context, scope);
}

Status StringFunctions::str_to_map_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    return StringFunctions::split_close(context, scope);
}

/**
* @param: [array_string, delimiter]
* @paramType: [ArrayBinaryColumn, BinaryColumn]
* @return: MapColumn map<string,string>

 the original str_to_map(str, del1, del2) is rewritten to str_to_map(split(str, del1), del2), the first input results
 from split(str, del1), its return type is array_string, note each array's item wouldn't NULL.

 empty array or string results into "" key, and not-found delimiter case causes NULL value.

 TODO: split UTF8 chinese character according to its size, which would be greater than 1.
*/

StatusOr<ColumnPtr> StringFunctions::str_to_map_v1(FunctionContext* context, const Columns& columns) {
    DCHECK_EQ(columns.size(), 2);
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    // decompose array<string>
    auto array_str_column = ColumnHelper::unpack_and_duplicate_const_column(columns[0]->size(), columns[0]);
    NullColumn::Ptr nulls = nullptr;
    if (array_str_column->is_nullable()) {
        nulls = down_cast<const NullableColumn*>(array_str_column.get())->null_column();
    }
    const auto* array_str = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(array_str_column.get()));
    auto offsets = array_str->offsets_column();
    auto nullable_str = array_str->elements_column(); // no null here

    // construct result
    size_t str_num = nullable_str->size();
    size_t column_size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> keys_builder(str_num);
    ColumnBuilder<TYPE_VARCHAR> values_builder(str_num);
    auto res_null = NullColumn::create();
    auto res_offsets = UInt32Column::create();
    res_offsets->reserve(nullable_str->size() + 1);
    res_offsets->append(0);
    res_null->resize(column_size);

    // The entries of the current row, kept across rows so that a row allocates nothing. They are collected from
    // the last string to the first so that the last duplicate key wins, and emitted in reverse.
    struct Entry {
        Slice key;
        Slice value;
        bool value_is_null;
    };
    std::vector<Entry> entries;
    auto add_if_unique = [&entries](Slice key, Slice value, bool value_is_null) {
        for (const auto& e : entries) {
            if (key == e.key) {
                return;
            }
        }
        entries.push_back({key, value, value_is_null});
    };
    ColumnViewer string_viewer = ColumnViewer<TYPE_VARCHAR>(nullable_str);
    ColumnViewer delimiter_viewer = ColumnViewer<TYPE_VARCHAR>(
            ColumnHelper::unpack_and_duplicate_const_column(column_size, columns[1])); // column range

    for (auto i = 0; i < column_size; ++i) {
        // either null input results into null to keep consistent with split()
        if ((nulls != nullptr && nulls->get_data()[i]) || delimiter_viewer.is_null(i)) {
            res_null->get_data()[i] = 1;
            res_offsets->append(res_offsets->get_data().back());
            continue;
        }
        res_null->get_data()[i] = 0;
        // empty array return {"":NULL}
        if (offsets->get_data()[i] == offsets->get_data()[i + 1]) {
            keys_builder.append("");
            values_builder.append_null();
            res_offsets->append(res_offsets->get_data().back() + 1);
            continue;
        }
        Slice delimiter = delimiter_viewer.value(i);
        entries.clear();

        // reverse order to get the last win.
        for (ssize_t off = offsets->get_data()[i + 1] - 1; off >= offsets->get_data()[i]; --off) {
            Slice haystack = string_viewer.value(off);
            if (haystack.empty()) { // return {"":NULL}
                add_if_unique(Slice(""), Slice(), true);
                continue;
            }
            if (delimiter.size == 0) { // return {`1-th`:`rest`}
                // A truncated/invalid UTF-8 lead byte can claim more bytes than the haystack holds.
                // Clamp char_size so the key slice stays in bounds and `haystack.size - char_size`
                // (the value length) does not underflow into a huge size_t.
                auto char_size = std::min<size_t>(UTF8_BYTE_LENGTH_TABLE[static_cast<unsigned char>(haystack.data[0])],
                                                  haystack.size);
                add_if_unique(Slice(haystack.data, char_size),
                              Slice(haystack.data + char_size, haystack.size - char_size), false);
            } else {
                char* pos = nullptr;
                if (delimiter.size == 1) {
                    pos = reinterpret_cast<char*>(memchr(haystack.data, delimiter.data[0], haystack.size));
                } else {
                    pos = reinterpret_cast<char*>(memmem(haystack.data, haystack.size, delimiter.data, delimiter.size));
                }
                if (pos != nullptr) { // return {`0-pos`:`rest`}
                    auto offset = pos - haystack.data + delimiter.size;
                    add_if_unique(Slice(haystack.data, pos - haystack.data),
                                  Slice(haystack.data + offset, haystack.size - offset), false);
                } else { // return {`all`:null}
                    add_if_unique(Slice(haystack.data, haystack.size), Slice(), true);
                }
            }
        }
        // append in order
        res_offsets->append(res_offsets->get_data().back() + entries.size());
        for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
            keys_builder.append(it->key);
            if (it->value_is_null) {
                values_builder.append_null();
            } else {
                values_builder.append(it->value);
            }
        }
    }

    auto map = MapColumn::create(keys_builder.build_nullable_column(), values_builder.build_nullable_column(),
                                 std::move(res_offsets));
    return NullableColumn::create(std::move(map), std::move(res_null));
}

} // namespace starrocks
