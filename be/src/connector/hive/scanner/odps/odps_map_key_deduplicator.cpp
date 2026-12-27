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

#include "connector/hive/scanner/odps/odps_map_key_deduplicator.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <numeric>
#include <span>
#include <type_traits>

#include "base/hash/hash_util.hpp"
#include "base/phmap/phmap.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "column/map_column.h"

namespace starrocks {
namespace {
using CancelCheck = std::function<bool()>;
constexpr uint32_t kCancelInterval = 4096;
constexpr uint32_t kSmallMapSize = 4;

// Java Float.equals and Double.equals collapse NaN payloads and distinguish the two zeros.
// The same canonical representation must be used for both lookup and hashing.
template <typename T>
uint64_t floating_key(T value) {
    if (std::isnan(value)) {
        value = std::numeric_limits<T>::quiet_NaN();
    }
    return std::bit_cast<std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>>(value);
}

size_t replace_map_column_suffix(Column* column, uint32_t first_entry, const std::vector<uint32_t>& indices) {
    auto selected = column->clone_empty();
    selected->append_selective(*column, indices);
    if (first_entry == 0) {
        column->swap_column(*selected);
    } else {
        column->resize(first_entry);
        column->append(*selected, 0, indices.size());
    }
    // After a swap the original column is the temporary storage. The output is charged to the chunk.
    return selected->memory_usage();
}

// Real entry positions are bounded by INT32_MAX when appending MAP offsets.
constexpr uint32_t kDroppedEntry = UINT32_MAX;

// Keep the first key and replace its value index on each duplicate. Indices are
// allocated only for the suffix starting at the first affected row.
struct Duplicates {
    std::span<uint32_t> offsets;
    const std::function<int64_t(size_t)>& timestamp;
    const std::vector<uint32_t>& hashes;
    size_t& peak_bytes;
    size_t first_row = 0;
    std::vector<uint32_t> value_indices{};

    // The row-local hash table and the temporary columns live in different phases.
    void account_peak(size_t phase_bytes) const {
        const size_t shared_bytes = (hashes.capacity() + value_indices.capacity()) * sizeof(uint32_t);
        peak_bytes = std::max(peak_bytes, shared_bytes + phase_bytes);
    }

    Status record(size_t row, uint32_t original, uint32_t replacement) {
        // Nanosecond truncation or a clock rollback can collapse distinct instants into one DATETIME.
        if (timestamp && timestamp(original - offsets.front()) != timestamp(replacement - offsets.front())) {
            return Status::DataQualityError("Distinct ODPS MAP timestamp keys map to the same StarRocks DATETIME");
        }
        if (value_indices.empty()) {
            first_row = row;
            value_indices.resize(offsets.back() - offsets[row]);
            std::iota(value_indices.begin(), value_indices.end(), offsets[row]);
        }
        const uint32_t start = offsets[first_row];
        value_indices[original - start] = replacement;
        value_indices[replacement - start] = kDroppedEntry;
        return Status::OK();
    }

    Status compact(MapColumn* map, bool keys_pruned, bool floating, const CancelCheck& cancelled);
};

// Compact only the appended suffix. Earlier rows may already contain results from other parent ranges.
Status Duplicates::compact(MapColumn* map, bool keys_pruned, bool floating, const CancelCheck& cancelled) {
    const uint32_t start = offsets[first_row];
    // Equal keys can be taken from the last entry too, except that Java keeps
    // the first NaN payload even when the last NaN supplies the value.
    const bool keep_first_key = floating && !keys_pruned;
    std::vector<uint32_t> key_indices;
    size_t column_bytes = 0;
    DeferOp account([&] { account_peak(column_bytes + key_indices.capacity() * sizeof(uint32_t)); });
    uint32_t entry = start;
    size_t kept = 0;
    for (size_t row = first_row; row + 1 < offsets.size(); ++row) {
        for (; entry < offsets[row + 1]; ++entry) {
            if ((entry - start) % kCancelInterval == 0 && cancelled && cancelled()) {
                return Status::Cancelled("ODPS scan cancelled");
            }
            const auto value_index = value_indices[entry - start];
            if (value_index != kDroppedEntry) {
                value_indices[kept++] = value_index;
                if (keep_first_key) {
                    key_indices.push_back(entry);
                }
            }
        }
        offsets[row + 1] = start + kept;
    }
    value_indices.resize(kept);
    if (!keys_pruned) {
        if (cancelled && cancelled()) return Status::Cancelled("ODPS scan cancelled");
        column_bytes = replace_map_column_suffix(map->keys_column_raw_ptr(), start,
                                                 keep_first_key ? key_indices : value_indices);
    }
    if (cancelled && cancelled()) return Status::Cancelled("ODPS scan cancelled");
    const size_t value_bytes = replace_map_column_suffix(map->values_column_raw_ptr(), start, value_indices);
    if (start == 0 && !keys_pruned) {
        // During the key swap the original values are still live. Only the compacted
        // values are charged to the output chunk, so include the excess in this phase.
        const size_t retained = map->values().memory_usage();
        if (value_bytes > retained) column_bytes += value_bytes - retained;
    }
    column_bytes = std::max(column_bytes, value_bytes);
    return Status::OK();
}

// Hash the suffix once, starting at the first row that needs a hash table.
Status hash_keys(const Column& keys, uint32_t begin, uint32_t end, std::vector<uint32_t>* hashes,
                 const CancelCheck& cancelled) {
    // A nonzero seed distinguishes zero-filled strings of different lengths.
    hashes->assign(end - begin, HashUtil::FNV_SEED);
    for (uint32_t pos = begin; pos < end;) {
        const auto next = std::min(end, pos + kCancelInterval);
        keys.fnv_hash_rebased(hashes->data() + (pos - begin), pos, next);
        if (next < end && cancelled && cancelled()) return Status::Cancelled("ODPS scan cancelled");
        pos = next;
    }
    return Status::OK();
}

} // namespace

Status OdpsMapKeyDeduplicator::apply(MapColumn* map, size_t first_row, const Column* pruned_keys, LogicalType key_type,
                                     const std::function<int64_t(size_t)>& source_timestamp,
                                     const CancelCheck& cancelled) {
    // All positions refer to the output MAP. Only the pruned key column starts at zero.
    auto& all_offsets = map->offsets_column_raw_ptr()->get_data();
    auto offsets = std::span(all_offsets.data(), all_offsets.size()).subspan(first_row);
    Duplicates duplicates{offsets, source_timestamp, _hashes, _peak_bytes};
    const auto& keys = pruned_keys ? *pruned_keys : map->keys();
    const uint32_t key_base = pruned_keys ? offsets.front() : 0;
    const bool floating = key_type == TYPE_FLOAT || key_type == TYPE_DOUBLE;
    const Column* data = floating ? ColumnHelper::get_data_column(&keys) : nullptr;
    auto bits = [&](uint32_t i) {
        const auto pos = i - key_base;
        return key_type == TYPE_FLOAT ? floating_key(down_cast<const FloatColumn*>(data)->immutable_data()[pos])
                                      : floating_key(down_cast<const DoubleColumn*>(data)->immutable_data()[pos]);
    };
    auto equal = [&](uint32_t a, uint32_t b) {
        return floating ? bits(a) == bits(b) : static_cast<bool>(keys.equals(a - key_base, keys, b - key_base));
    };
    uint32_t hash_base = offsets.back();
    auto hash = [&](uint32_t i) -> size_t {
        return floating ? std::hash<uint64_t>{}(bits(i)) : _hashes[i - hash_base];
    };

    for (size_t row = 0; row + 1 < offsets.size(); ++row) {
        const uint32_t begin = offsets[row];
        const uint32_t stop = offsets[row + 1];
        const uint32_t count = stop - begin;
        if (count <= 1) continue;
        if (count <= kSmallMapSize) {
            // Match the first occurrence even when the same key appears three times.
            for (uint32_t i = begin + 1; i < stop; ++i) {
                for (uint32_t j = begin; j < i; ++j) {
                    if (equal(j, i)) {
                        RETURN_IF_ERROR(duplicates.record(row, j, i));
                        break;
                    }
                }
            }
            continue;
        }
        if (!floating && hash_base == offsets.back()) {
            hash_base = begin;
            RETURN_IF_ERROR(hash_keys(keys, begin - key_base, offsets.back() - key_base, &_hashes, cancelled));
        }
        // Keep the table row-local. Clearing a table grown for one outlier
        // would otherwise revisit all its buckets for each subsequent small map.
        phmap::flat_hash_set<uint32_t, decltype(hash), decltype(equal)> seen(0, hash, equal);
        seen.reserve(count);
        // The first duplicate can allocate value_indices while this table is still live.
        DeferOp account([&] { duplicates.account_peak(seen.capacity() * (sizeof(uint32_t) + 1 /* control byte */)); });
        for (uint32_t i = begin; i < stop; ++i) {
            if (i % kCancelInterval == 0 && cancelled && cancelled()) {
                return Status::Cancelled("ODPS scan cancelled");
            }
            const auto [it, inserted] = seen.insert(i);
            if (!inserted) {
                RETURN_IF_ERROR(duplicates.record(row, *it, i));
            }
        }
    }
    if (!duplicates.value_indices.empty()) {
        return duplicates.compact(map, pruned_keys != nullptr, floating, cancelled);
    }
    return Status::OK();
}

} // namespace starrocks
