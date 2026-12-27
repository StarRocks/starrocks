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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

#include "common/status.h"
#include "types/logical_type.h"

namespace starrocks {
class Column;
class MapColumn;

// One per MAP binding. Only the hash buffer and memory accounting survive an append.
class OdpsMapKeyDeduplicator {
public:
    // Retain the first key and last value. Optional inputs cover only the newly appended rows.
    Status apply(MapColumn* map, size_t first_row, const Column* pruned_keys, LogicalType key_type,
                 const std::function<int64_t(size_t)>& source_timestamp, const std::function<bool()>& cancelled);
    int64_t scratch_bytes() const { return std::max(_peak_bytes, _hashes.capacity() * sizeof(uint32_t)); }

private:
    std::vector<uint32_t> _hashes;
    size_t _peak_bytes = 0;
};

} // namespace starrocks
