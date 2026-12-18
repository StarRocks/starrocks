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

#include "column/column.h"
#include "column/column_access_path.h"
#include "column/const_column.h"

namespace starrocks {

// A ColumnAccessPath may reach only part of an ARRAY or MAP. The part it does not reach is not read; a
// ConstColumn placeholder stands in for it. Every iterator filling such a column decides with these helpers,
// so that a scan gets the same column shape from every segment.

// Whether |path| reads only the offsets of an ARRAY.
inline bool reads_array_offsets_only(const ColumnAccessPath* path) {
    return path != nullptr && path->children().size() == 1 && path->children()[0]->is_offset();
}

struct MapAccess {
    bool keys = true;
    bool values = true;
};

// The parts of a MAP |path| reads: OFFSET reads neither, KEY the keys, ALL or INDEX both.
inline MapAccess map_access(const ColumnAccessPath* path) {
    if (path == nullptr || path->children().empty()) {
        return {};
    }
    MapAccess access{false, false};
    for (const auto& child : path->children()) {
        if (child->is_key()) {
            access.keys = true;
        }
        if (child->is_all() || child->is_index()) {
            access.keys = true;
            access.values = true;
        }
    }
    return access;
}

// Appends |count| rows to |part|, a part of a column that is not read.
inline void append_unread_rows(ColumnPtr& part, size_t count) {
    if (part->is_constant()) {
        part->as_mutable_raw_ptr()->append_default(count);
    } else {
        part->as_mutable_raw_ptr()->append_default(1);
        part = ConstColumn::create(part, count);
    }
}

} // namespace starrocks
