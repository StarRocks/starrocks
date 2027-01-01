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

#include "exprs/table_function/json_each.h"

#include "column/column_helper.h"
#include "column/vectorized_fwd.h"
#include "exprs/table_function/table_function.h"
#include "velocypack/vpack.h"

namespace starrocks {

std::pair<Columns, UInt32Column::Ptr> JsonEach::process(RuntimeState* runtime_state, TableFunctionState* state) const {
    size_t num_input_rows = 0;
    const Column* json_input = nullptr;
    JsonColumn* json_column = nullptr;
    if (!state->get_columns().empty()) {
        Column* arg0 = state->get_columns()[0].get();
        num_input_rows = arg0->size();
<<<<<<< HEAD
        json_column = down_cast<JsonColumn*>(ColumnHelper::get_data_column(arg0));
=======
        json_input = arg0.get();
        json_column = down_cast<JsonColumn*>(ColumnHelper::get_data_column(arg0->as_mutable_raw_ptr()));
    }

    BinaryColumn::MutablePtr key_column_ptr = BinaryColumn::create();
    JsonColumn::MutablePtr value_column_ptr = JsonColumn::create();
    if (required) {
        key_column_ptr->reserve(chunk_size);
        value_column_ptr->reserve(chunk_size);
>>>>>>> 29f73bf ([BugFix] Fix constant arguments in streaming pre-aggregation, OR bloom filter pruning, array_sum folding and other wrong results (#89259))
    }
    state->set_processed_rows(num_input_rows);

    Columns result;
    BinaryColumn::Ptr key_column_ptr = BinaryColumn::create();
    JsonColumn::Ptr value_column_ptr = JsonColumn::create();
    result.emplace_back(key_column_ptr);
    result.emplace_back(value_column_ptr);
    auto offset_column = UInt32Column::create();
    int offset = 0;
    offset_column->append(offset);

<<<<<<< HEAD
    for (int i = 0; i < num_input_rows; i++) {
        const JsonValue* json = json_column->get_object(i);
        DCHECK(!!json);
        vpack::Slice json_slice = json->to_vslice();
        if (json_slice.isObject()) {
            for (auto [key, value] : vpack::ObjectIterator(json_slice)) {
                std::string_view key_str = key.stringView();
                key_column_ptr->append(Slice(key_str.data(), key_str.size()));
                value_column_ptr->append(JsonValue(value));
                offset++;
            }
        } else if (json_slice.isArray()) {
            int arr_idx = 0;
            for (auto value : vpack::ArrayIterator(json_slice)) {
                std::string key = std::to_string(arr_idx);
                key_column_ptr->append(Slice(key));
                value_column_ptr->append(JsonValue(value));
                offset++;
                arr_idx++;
=======
    size_t cur_row = state->processed_rows();
    auto move_to_next_row = [&]() {
        cur_row++;
        state->set_processed_rows(cur_row);
        state->set_offset(0);
    };

    uint32_t emitted = 0;
    while (emitted < chunk_size && cur_row < num_input_rows) {
        // One bracket per input row touched by this batch: bracket k belongs to input row
        // (processed_rows() on entry) + k, which is how the operator picks the outer-column row.
        offset_column->append(emitted);

        // The data column can hold any value under a NULL row, e.g. a[1] of an empty array leaves the value of another row.
        if (json_input->is_null(cur_row)) {
            move_to_next_row();
            continue;
        }

        const JsonValue* json = json_column->get_object(cur_row);
        DCHECK(!!json);
        const vpack::Slice json_slice = json->to_vslice();
        const bool is_object = json_slice.isObject();
        const bool is_array = !is_object && json_slice.isArray();
        if (!is_object && !is_array) {
            // Scalars expand to nothing - a zero-length bracket, exactly as before.
            move_to_next_row();
            continue;
        }

        // length() covers both shapes; the Object-only objectLength() is private in this vpack build.
        const uint64_t members = json_slice.length();
        const auto cursor = static_cast<uint64_t>(state->get_offset());
        DCHECK_LE(cursor, members);
        const uint64_t slice_len = std::min<uint64_t>(members - cursor, chunk_size - emitted);

        // When the expanded values are not required the operator reads nothing but the bracket counts
        // (they drive outer-column replication), so no key has to be copied and no value sub-tree
        // extracted: how many rows this value expands to is its member count, which is O(1).
        if (required) {
            for (uint64_t k = cursor; k < cursor + slice_len; ++k) {
                if (is_object) {
                    const std::string_view key_str = json_slice.keyAt(k).stringView();
                    key_column_ptr->append(Slice(key_str.data(), key_str.size()));
                    value_column_ptr->append(JsonValue(json_slice.valueAt(k)));
                } else {
                    // The key of an array member is its index in the whole array, so it is the cursor
                    // that numbers them, not a counter local to this batch.
                    const std::string key = std::to_string(k);
                    key_column_ptr->append(Slice(key));
                    value_column_ptr->append(JsonValue(json_slice.at(k)));
                }
>>>>>>> 29f73bf ([BugFix] Fix constant arguments in streaming pre-aggregation, OR bloom filter pruning, array_sum folding and other wrong results (#89259))
            }
        }

        offset_column->append(offset);
    }

    return std::make_pair(std::move(result), std::move(offset_column));
}

} // namespace starrocks
