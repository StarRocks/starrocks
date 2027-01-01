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

#pragma once

#include <vector>

#include "column/datum.h"
#include "column/schema.h"
#include "storage/short_key_index.h"

namespace starrocks {

// SeekTuple represent the values of key columns, including NULL.
// The column id of columns specified in |_schema| must be continuously and started from zero.
class SeekTuple {
public:
    // default is infinite.
    SeekTuple() = default;

    SeekTuple(Schema schema, std::vector<Datum> values) : _schema(std::move(schema)), _values(std::move(values)) {
#ifndef NDEBUG
        if (_schema.sort_key_idxes().empty()) {
            // Ensure the key columns are continuous and started from zero.
            // But the value columns may not be continuous in delta column.
            for (size_t i = 0; i < _schema.num_key_fields(); i++) {
                CHECK_EQ(ColumnId(i), _schema.field(i)->id());
            }
        }
#endif
    }

    bool empty() const { return _values.empty(); }

    const Schema& schema() const { return _schema; }

    size_t columns() const { return _values.size(); }

    // Return the value of i-th column.
    const Datum& get(int i) const { return _values[i]; }

    // Encode the first Min(|num_short_keys|, |columns|) values for short key index lookup.
    // if |num_short_keys| is greater than |columns|, one additional char |padding| will be
    // appended at the tail.
    std::string short_key_encode(size_t num_short_keys, uint8_t padding) const;

    std::string short_key_encode(size_t num_short_keys, std::vector<uint32_t> short_key_idxes, uint8_t padding) const;

<<<<<<< HEAD
    void convert_to(SeekTuple* new_tuple, const std::vector<LogicalType>& new_types) const;
=======
    // Encode the key to look up in the short key index. |upper_bound| tells whether the result is passed to the
    // index's upper_bound() or lower_bound().
    //
    // The short key encoding of DECIMAL256 is empty, so index entries are ordered only by the columns before the
    // first DECIMAL256 one. If the key reaches such a column, the result covers every entry that shares the columns
    // before it, whatever |padding| is, and the caller has to find the exact row in that wider range.
    std::string short_key_index_bound(size_t num_short_keys, uint8_t padding, bool upper_bound) const;
>>>>>>> ff95e99 ([BugFix] Fix COUNT(DISTINCT) over empty frames, DECIMAL256 short key lookup, VARBINARY in conditional functions and two other small bugs (#89240))

    std::string debug_string() const;

private:
    Schema _schema;
    std::vector<Datum> _values;
};

inline std::string SeekTuple::short_key_encode(size_t num_short_keys, uint8_t padding) const {
    std::string output;
    size_t n = std::min(num_short_keys, _values.size());
    for (auto cid = 0; cid < n; cid++) {
        if (_values[cid].is_null()) {
            output.push_back(KEY_NULL_FIRST_MARKER);
        } else {
            output.push_back(KEY_NORMAL_MARKER);
            _schema.field(cid)->encode_ascending(_values[cid], &output);
        }
    }
    if (_values.size() < num_short_keys) {
        output.push_back(padding);
    }
    return output;
}

inline std::string SeekTuple::short_key_index_bound(size_t num_short_keys, uint8_t padding, bool upper_bound) const {
    const size_t n = std::min(num_short_keys, columns());
    for (size_t cid = 0; cid < n; cid++) {
        if (schema().field(cid)->type()->type() == TYPE_DECIMAL256) {
            std::string output = short_key_encode(cid, padding);
            output.push_back(upper_bound ? KEY_MAXIMAL_MARKER : KEY_MINIMAL_MARKER);
            return output;
        }
    }
    return short_key_encode(num_short_keys, padding);
}

inline std::string SeekTuple::short_key_encode(size_t num_short_keys, std::vector<uint32_t> sort_key_idxes,
                                               uint8_t padding) const {
    std::string output;
    DCHECK(num_short_keys <= sort_key_idxes.size())
            << "num short key: " << num_short_keys << " vs " << sort_key_idxes.size();
    size_t n = std::min(num_short_keys, _values.size());
    size_t val_num = _values.size();
    for (auto i = 0; i < n; i++) {
        if (sort_key_idxes[i] >= val_num || _values[sort_key_idxes[i]].is_null()) {
            output.push_back(KEY_NULL_FIRST_MARKER);
        } else {
            output.push_back(KEY_NORMAL_MARKER);
            _schema.field(sort_key_idxes[i])->encode_ascending(_values[sort_key_idxes[i]], &output);
        }
    }
    if (_values.size() < num_short_keys) {
        output.push_back(padding);
    }
    return output;
}

} // namespace starrocks
