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

#include "storage_primitive/bitmap_range_iterator.h"
#include "storage_primitive/range.h"

namespace starrocks {

// The set rows of |roaring| as ascending, non-adjacent ranges, decoded one row at a time through CRoaring's public
// iterator. Uses the public API only; roaring2range falls back to it when config::enable_roaring_container_walk is off.
static inline SparseRange<> roaring2range_general(const Roaring& roaring) {
    SparseRange<> range;
    BitmapRangeIterator iter(roaring);
    uint32_t from;
    uint32_t to;
    while (iter.next_range(&from, &to)) {
        range.add(Range<>(from, to));
    }
    return range;
}

// The ranges holding the first |size| set rows at or after |start|, decoded one row at a time.
static inline SparseRange<> roaring2range_general(const Roaring& roaring, uint32_t start, uint32_t size) {
    SparseRange<> range;
    BitmapRangeIterator iter(roaring, start);
    uint32_t from;
    uint32_t to;
    while (size > 0 && iter.next_range(size, &from, &to)) {
        range.add(Range<>(from, to));
        size -= (to - from);
    }
    return range;
}

// The same ranges as roaring2range_general. With config::enable_roaring_container_walk (the default) it reads the
// containers directly -- a run is copied, an array is grouped into consecutive values, a bitset is scanned a 64-bit
// word at a time -- so the cost follows the number of containers and ranges, not the number of set rows. That walk
// depends on CRoaring's internal container layout (the fields are listed in roaring2range.cpp); with the config off
// it calls roaring2range_general instead.
SparseRange<> roaring2range(const Roaring& roaring);

// The ranges holding the first |size| set rows at or after |start|; see above for the two paths.
SparseRange<> roaring2range(const Roaring& roaring, uint32_t start, uint32_t size);

static inline Roaring range2roaring(const SparseRange<>& range) {
    Roaring roaring;
    for (SparseRangeIterator<> iter = range.new_iterator(); iter.has_more(); /**/) {
        Range<> r = iter.next(1000000);
        roaring.addRange(r.begin(), r.end());
    }
    return roaring;
}

} // namespace starrocks
