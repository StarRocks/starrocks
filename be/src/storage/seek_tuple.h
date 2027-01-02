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

#include <memory>
#include <vector>

#include "column/schema.h"
#include "storage/base/short_key_index.h"
#include "storage_primitive/key_coder.h"
#include "types/datum.h"

namespace starrocks {

// SeekTuple represent the values of key columns, including NULL.
// The column id of columns specified in |_schema| must be continuously and started from zero.
class SeekTuple {
public:
    // default is infinite.
    SeekTuple() = default;

    SeekTuple(Schema schema, std::vector<Datum> values) {
        auto rep = std::make_shared<Rep>(Rep{std::move(schema), std::move(values)});
        // Copying a Schema marks the source as sharing its name index. Do it once here, before the tuple is
        // shared, so that copies of schema() made by concurrent readers only read the source.
        { [[maybe_unused]] Schema mark_shared(rep->schema); }
        _rep = std::move(rep);
#ifndef NDEBUG
        const Schema& s = _rep->schema;
        if (s.sort_key_idxes().empty()) {
            // Ensure the key columns are continuous and started from zero.
            // But the value columns may not be continuous in delta column.
            for (size_t i = 0; i < s.num_key_fields(); i++) {
                CHECK_EQ(ColumnId(i), s.field(i)->id());
            }
        }
#endif
    }

    bool empty() const { return _values().empty(); }

    const Schema& schema() const { return _rep != nullptr ? _rep->schema : empty_schema(); }

    size_t columns() const { return _values().size(); }

    // Return the value of i-th column.
    const Datum& get(int i) const { return _values()[i]; }

    // Encode the first Min(|num_short_keys|, |columns|) values for short key index lookup.
    // if |num_short_keys| is greater than |columns|, one additional char |padding| will be
    // appended at the tail.
    std::string short_key_encode(size_t num_short_keys, uint8_t padding) const;

    std::string short_key_encode(size_t num_short_keys, std::vector<uint32_t> short_key_idxes, uint8_t padding) const;

    // Encode the key to look up in the short key index. |upper_bound| tells whether the result is passed to the
    // index's upper_bound() or lower_bound().
    //
    // Index entries are ordered only by the columns before the first one that breaks_short_key_order(). If the key
    // reaches such a column, the result covers every entry that shares the columns before it, whatever |padding| is,
    // and the caller has to find the exact row in that wider range.
    std::string short_key_index_bound(size_t num_short_keys, uint8_t padding, bool upper_bound) const;

    // Whether short key index entries are not ordered as the rows are from a column of |type| on. |is_last| tells
    // whether it is the last short key column.
    // - The short key encoding of DECIMAL256 is empty.
    // - VARBINARY is encoded without a terminator, so a value and a longer one it is a prefix of compare by the bytes
    //   of the next column. VARCHAR has the same encoding, but FE always ends the short key with it.
    static bool breaks_short_key_order(LogicalType type, bool is_last) {
        return type == TYPE_DECIMAL256 || (type == TYPE_VARBINARY && !is_last);
    }

    std::string debug_string() const;

private:
    // A tuple is immutable once built, and SeekRanges are copied into the read options of every
    // rowset and segment a scan opens. Sharing the schema and values makes such a copy a reference
    // count bump instead of a deep copy of a Schema and a Datum vector.
    struct Rep {
        Schema schema;
        std::vector<Datum> values;
    };

    static const Schema& empty_schema() {
        static const Schema kEmptySchema;
        return kEmptySchema;
    }

    const std::vector<Datum>& _values() const {
        static const std::vector<Datum> kEmptyValues;
        return _rep != nullptr ? _rep->values : kEmptyValues;
    }

    std::shared_ptr<const Rep> _rep;
};

inline std::string SeekTuple::short_key_encode(size_t num_short_keys, uint8_t padding) const {
    const auto& values = _values();
    std::string output;
    size_t n = std::min(num_short_keys, values.size());
    for (auto cid = 0; cid < n; cid++) {
        if (values[cid].is_null()) {
            output.push_back(KEY_NULL_FIRST_MARKER);
        } else {
            output.push_back(KEY_NORMAL_MARKER);
            const auto& field = *schema().field(cid);
            if (field.short_key_length() > 0) {
                const KeyCoder* coder = get_key_coder(field.type()->type());
                coder->encode_ascending(values[cid], field.short_key_length(), &output);
            }
        }
    }
    if (values.size() < num_short_keys) {
        output.push_back(padding);
    }
    return output;
}

inline std::string SeekTuple::short_key_index_bound(size_t num_short_keys, uint8_t padding, bool upper_bound) const {
    const size_t n = std::min(num_short_keys, columns());
    for (size_t cid = 0; cid < n; cid++) {
        if (breaks_short_key_order(schema().field(cid)->type()->type(), cid + 1 == num_short_keys)) {
            std::string output = short_key_encode(cid, padding);
            output.push_back(upper_bound ? KEY_MAXIMAL_MARKER : KEY_MINIMAL_MARKER);
            return output;
        }
    }
    return short_key_encode(num_short_keys, padding);
}

inline std::string SeekTuple::short_key_encode(size_t num_short_keys, std::vector<uint32_t> sort_key_idxes,
                                               uint8_t padding) const {
    const auto& values = _values();
    std::string output;
    DCHECK(num_short_keys <= sort_key_idxes.size())
            << "num short key: " << num_short_keys << " vs " << sort_key_idxes.size();
    size_t n = std::min(num_short_keys, values.size());
    size_t val_num = values.size();
    for (auto i = 0; i < n; i++) {
        if (sort_key_idxes[i] >= val_num || values[sort_key_idxes[i]].is_null()) {
            output.push_back(KEY_NULL_FIRST_MARKER);
        } else {
            output.push_back(KEY_NORMAL_MARKER);
            const auto& field = *schema().field(sort_key_idxes[i]);
            if (field.short_key_length() > 0) {
                const KeyCoder* coder = get_key_coder(field.type()->type());
                coder->encode_ascending(values[sort_key_idxes[i]], field.short_key_length(), &output);
            }
        }
    }
    if (values.size() < num_short_keys) {
        output.push_back(padding);
    }
    return output;
}

} // namespace starrocks
