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

#include "base/metrics.h"

namespace starrocks {

class FlatJsonMetrics {
public:
    FlatJsonMetrics() = default;
    explicit FlatJsonMetrics(MetricRegistry* registry) { install(registry); }
    ~FlatJsonMetrics() = default;

    static FlatJsonMetrics* instance();

    void install(MetricRegistry* registry);

    METRIC_DEFINE_INT_COUNTER(flat_json_segment_write_total, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_COUNTER(flat_json_write_rows_total, MetricUnit::ROWS);
    METRIC_DEFINE_INT_COUNTER(flat_json_paths_discovered_total, MetricUnit::NOUNIT);
    METRIC_DEFINE_INT_COUNTER(flat_json_paths_extracted_total, MetricUnit::NOUNIT);
    METRIC_DEFINE_INT_COUNTER(flat_json_access_hit_total, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_COUNTER(flat_json_access_miss_total, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_COUNTER(flat_json_cast_duration_ns_total, MetricUnit::NANOSECONDS);
    METRIC_DEFINE_INT_COUNTER(flat_json_merge_duration_ns_total, MetricUnit::NANOSECONDS);
    METRIC_DEFINE_INT_COUNTER(flat_json_flatten_duration_ns_total, MetricUnit::NANOSECONDS);
    METRIC_DEFINE_INT_COUNTER(flat_json_compaction_total, MetricUnit::OPERATIONS);
    // Flat JSON compactions written as their chunks arrive instead of buffering the whole output segment.
    METRIC_DEFINE_INT_COUNTER(flat_json_compaction_streaming_total, MetricUnit::OPERATIONS);
    // Compaction reads of a JSON column whose whole-JSON inputs are read into the flat inputs' layout.
    METRIC_DEFINE_INT_COUNTER(flat_json_compaction_mixed_inputs_total, MetricUnit::OPERATIONS);
    // Flat JSON compactions that outgrew their buffer without a flat layout and wrote the segment as whole JSON.
    METRIC_DEFINE_INT_COUNTER(flat_json_compaction_plain_fallback_total, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_COUNTER(flat_json_compaction_schema_change_total, MetricUnit::OPERATIONS);
<<<<<<< HEAD
=======
    // Compactions that could not flatten and wrote the column as plain JSON instead. Without this the
    // fallback is invisible: flat_json_compaction_total is incremented before any write, so it counts
    // a fallback as a flat compaction, and the column silently changes shape with nothing to see.
    METRIC_DEFINE_INT_COUNTER(flat_json_compaction_fallback_total, MetricUnit::OPERATIONS);
    // Loads that could not flatten and wrote the column as plain JSON instead. The write path has the
    // same blind spot the compaction path had: flat_json_segment_write_total is incremented on entry to
    // _flat_column(), so a fallback is already counted as a flat segment write by the time it happens.
    // Counts only genuine failures -- a column with nothing worth flattening is not a fallback.
    METRIC_DEFINE_INT_COUNTER(flat_json_write_fallback_total, MetricUnit::OPERATIONS);
    // Loads that DECIDED not to flatten a column and wrote it as plain JSON instead. Deliberately
    // separate from flat_json_write_fallback_total: that one means flattening was attempted and
    // failed, this one means the deriver refused to attempt it because a configured threshold said
    // so. Folding the two together would cost the fallback counter its meaning as a failure signal,
    // and a decision that a config knob can reverse is not a failure.
    METRIC_DEFINE_INT_COUNTER(flat_json_write_declined_total, MetricUnit::OPERATIONS);
>>>>>>> 41d27c38f9a... [BugFix] Report why a JSON column was not flattened instead of staying silent (#62390)

private:
    MetricRegistry* _registry = nullptr;
};

} // namespace starrocks
