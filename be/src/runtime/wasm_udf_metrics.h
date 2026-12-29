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

// The counters of WebAssembly UDFs (exprs/udf/wasm): the module cache and the instances' memory. Here, below Expr, so that the BE installs them
// at start without depending on Expr.
struct WasmUdfMetrics {
    static WasmUdfMetrics& instance() {
        static auto* metrics = new WasmUdfMetrics();
        return *metrics;
    }

    void install(MetricRegistry* registry) {
        registry->register_metric("wasm_udf_module_compiled_total", &compiled);
        registry->register_metric("wasm_udf_module_compile_ms_total", &compile_ms);
        registry->register_metric("wasm_udf_module_load_failed_total", &failures);
        registry->register_metric("wasm_udf_module_memory_hit_total", &memory_hits);
        registry->register_metric("wasm_udf_module_disk_hit_total", &disk_hits);
        registry->register_metric("wasm_udf_module_loading", &loading);
        registry->register_metric("wasm_udf_module_memory_cache_bytes", &memory_bytes);
        registry->register_metric("wasm_udf_module_disk_cache_bytes", &disk_bytes);
        registry->register_metric("wasm_udf_instance_memory_bytes", &instance_memory_bytes);
    }

    // Modules compiled, and the milliseconds that took.
    METRIC_DEFINE_INT_COUNTER(compiled, MetricUnit::NOUNIT);
    METRIC_DEFINE_INT_COUNTER(compile_ms, MetricUnit::MILLISECONDS);
    // Modules that failed to load.
    METRIC_DEFINE_INT_COUNTER(failures, MetricUnit::NOUNIT);
    // Modules taken from memory and from the disk cache instead of compiled.
    METRIC_DEFINE_INT_COUNTER(memory_hits, MetricUnit::NOUNIT);
    METRIC_DEFINE_INT_COUNTER(disk_hits, MetricUnit::NOUNIT);
    // Modules being loaded now.
    METRIC_DEFINE_INT_GAUGE(loading, MetricUnit::NOUNIT);
    // The compiled code kept in memory, and on disk.
    METRIC_DEFINE_INT_GAUGE(memory_bytes, MetricUnit::BYTES);
    METRIC_DEFINE_INT_GAUGE(disk_bytes, MetricUnit::BYTES);
    // The linear memory of all instances, which their queries' mem trackers are also charged with.
    METRIC_DEFINE_INT_GAUGE(instance_memory_bytes, MetricUnit::BYTES);
};

} // namespace starrocks
