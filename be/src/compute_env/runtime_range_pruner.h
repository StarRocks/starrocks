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

#include <functional>
#include <memory>
#include <vector>

#include "column/global_dict/types_fwd_decl.h"
#include "common/status.h"
#include "storage_primitive/range.h"

namespace starrocks {
class SlotDescriptor;

class RuntimeFilterProbeDescriptor;
class PredicateParser;
class ColumnPredicate;
class RuntimeMembershipFilterEvalContext;

struct UnarrivedRuntimeFilterList {
    std::vector<const RuntimeFilterProbeDescriptor*> unarrived_runtime_filters;
    std::vector<const SlotDescriptor*> slot_descs;
    int32_t driver_sequence = -1;
    void add_unarrived_rf(const RuntimeFilterProbeDescriptor* desc, const SlotDescriptor* slot_desc,
                          int32_t driver_sequence_) {
        unarrived_runtime_filters.push_back(desc);
        slot_descs.push_back(slot_desc);
        driver_sequence = driver_sequence_;
    }
};

class RuntimeScanRangePruner {
public:
    using PredicatesRawPtrs = std::vector<const ColumnPredicate*>;
    using RuntimeFilterArrivedCallBack = std::function<Status(int, const PredicatesRawPtrs&)>;
    using RuntimeFilterArrivedWithFeedbackCallBack = std::function<StatusOr<bool>(int, const PredicatesRawPtrs&)>;
    static constexpr size_t rf_update_threshold = 4096 * 10;
    static constexpr size_t max_rf_update_threshold = rf_update_threshold * 256;

    RuntimeScanRangePruner() = default;
    RuntimeScanRangePruner(PredicateParser* parser, const UnarrivedRuntimeFilterList& params) {
        _parser = parser;
        _init(params);
    }

    Status update_range_if_arrived(const ColumnIdToGlobalDictMap* global_dictmaps,
                                   RuntimeFilterArrivedCallBack&& updater, bool force, size_t raw_read_rows) {
        if (_arrived_runtime_filters_masks.empty()) return Status::OK();
        return _update(global_dictmaps, std::move(updater), force, raw_read_rows);
    }

    Status update_range_if_arrived_with_feedback(const ColumnIdToGlobalDictMap* global_dictmaps,
                                                 RuntimeFilterArrivedWithFeedbackCallBack&& updater, bool force,
                                                 size_t raw_read_rows) {
        if (_arrived_runtime_filters_masks.empty()) return Status::OK();
        return _update_with_feedback(global_dictmaps, std::move(updater), force, raw_read_rows);
    }

    // True iff this scan has any pushdownable runtime filter registered (arrived or not). Lets the
    // vector stage apply the configured fallback policy when a runtime filter can only be evaluated
    // after the per-segment ANN search.
    bool has_runtime_filters() const { return !_arrived_runtime_filters_masks.empty(); }

private:
    std::vector<const RuntimeFilterProbeDescriptor*> _unarrived_runtime_filters;
    std::vector<const SlotDescriptor*> _slot_descs;
    int32_t _driver_sequence = -1;
    std::vector<bool> _arrived_runtime_filters_masks;
    std::vector<size_t> _rf_versions;
    std::vector<size_t> _rf_update_thresholds;
    std::vector<size_t> _last_update_raw_read_rows;
    PredicateParser* _parser = nullptr;

    // get predicates
    StatusOr<PredicatesRawPtrs> _get_predicates(const ColumnIdToGlobalDictMap* global_dictmaps, size_t idx,
                                                ObjectPool* pool);

    Status _update(const ColumnIdToGlobalDictMap* global_dictmaps, RuntimeFilterArrivedCallBack&& updater, bool force,
                   size_t raw_read_rows);

    Status _update_with_feedback(const ColumnIdToGlobalDictMap* global_dictmaps,
                                 RuntimeFilterArrivedWithFeedbackCallBack&& updater, bool force, size_t raw_read_rows);

    void _init(const UnarrivedRuntimeFilterList& params);
};
} // namespace starrocks
