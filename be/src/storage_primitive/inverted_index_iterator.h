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

#include <roaring/roaring.hh>
#include <string_view>

#include "common/status.h"
#include "storage_primitive/inverted_index_common.h"

namespace starrocks {

class InvertedIndexIterator {
public:
    virtual ~InvertedIndexIterator() = default;

    virtual Status read_from_inverted_index(std::string_view column_name, const void* query_value,
                                            InvertedIndexQueryType query_type, roaring::Roaring* bit_map) = 0;

    // Same as read_from_inverted_index(), for a caller that can also evaluate the predicate without the index, by
    // scanning `rows_to_scan` rows. The index may then decline a query whose lookup would cost more than that
    // scan: it returns Status::NotSupported and the caller evaluates the predicate itself. The default
    // implementation never declines.
    virtual Status try_read_from_inverted_index(std::string_view column_name, const void* query_value,
                                                InvertedIndexQueryType query_type, size_t rows_to_scan,
                                                roaring::Roaring* bit_map) {
        return read_from_inverted_index(column_name, query_value, query_type, bit_map);
    }

    virtual Status read_null(std::string_view column_name, roaring::Roaring* bit_map) = 0;

    virtual bool is_untokenized() const = 0;

    virtual Status close() { return Status::OK(); }
};

} // namespace starrocks
