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

#ifdef USE_STAROS

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "common/status.h"
#include "common/statusor.h"

namespace starcache {
class StarCache;
} // namespace starcache

namespace staros::starlet {
class Starlet;
namespace fslib {
class RemoteReadExecutor;
struct RemoteReadSchedulerOptions;
} // namespace fslib
} // namespace staros::starlet

namespace starrocks {

class StarOSWorker;
class TableMetricsManager;

std::optional<int32_t> starlet_request_timeout_ms(int64_t configured_timeout_ms, bool use_poco_client);

std::shared_ptr<StarOSWorker> get_staros_worker();
// Returns a strong reference, or nullptr once `shutdown_staros_worker()` has released the runtime.
// Callers must hold the returned pointer for as long as they use it: shutdown drops the global at
// any moment, and a raw pointer would dangle across the blocking starmgr RPCs behind these calls.
std::shared_ptr<staros::starlet::Starlet> get_starlet();

Status init_staros_worker(const std::shared_ptr<starcache::StarCache>& star_cache,
                          TableMetricsManager* table_metrics_mgr = nullptr);
void shutdown_staros_worker();
void set_starlet_in_shutdown();

// Applies the starlet_fslib_*_part_size BE configs to their starlet gflags, validating each value
// with starlet's own predicate, and s3_multipart_equal_part_size to the starlet gflag that decides
// how those parts are cut. Called during worker init; exposed for tests.
void apply_starlet_upload_threshold_configs();

// Applies remote_read_skip_contended_cache_writes to the starlet gflag of the same name. Called during worker init;
// exposed for tests.
void apply_remote_read_skip_contended_cache_writes();

// Checks the remote I/O scheduler configs when it is going to run (remote_io_scheduler_enable and the cache on).
// Only reads configs, so that startup can refuse an invalid value before any cache or thread exists.
Status validate_remote_io_scheduler_config();

// Turns io_coalesce_lake_read_enable off, recording false as its set value so that a rejected dynamic update rolls
// back to false. Returns the value it had. Called when the scheduler starts; exposed for tests.
bool turn_io_coalesce_lake_read_off();

// The scheduler options the configs give. Exposed for tests.
staros::starlet::fslib::RemoteReadSchedulerOptions remote_read_scheduler_options();

// The workload weights of |opts| as query:load:compaction:background:prefetch, for the scheduler's logs.
std::string describe_remote_read_weights(const staros::starlet::fslib::RemoteReadSchedulerOptions& opts);

// Enables the remote I/O scheduler of starlet when remote_io_scheduler_enable is set and the cache is on, and turns
// the lake read-ahead strategies it replaces off. Without the cache, or when the scheduler cannot start, it logs a
// warning and leaves the remote reads on their old paths. An invalid config is an error. Startup only: the options
// are fixed once the scheduler runs, and it cannot be turned off again.
Status enable_remote_io_scheduler();
// Applies remote_read_retain_prefetched_bytes to the starlet gflag of the same name, which budgets the finished
// read-ahead blocks starlet keeps in memory. A negative value is refused and the effective budget stays as it was.
// Called during worker init and on a dynamic config update, which rolls the config back on an error.
Status update_remote_read_retain_prefetched_bytes();

// Applies starlet_grpc_client_enable_http_proxy to the starlet gflag grpc_client_enable_http_proxy,
// which starlet reads whenever it creates a channel to StarMgr or to a peer. Called during worker
// init, before starlet creates any channel; exposed for tests.
void apply_starlet_grpc_client_proxy_config();

// Applies an update of the remote_read_* configs that size and weigh the running scheduler. Without a running scheduler
// the value is only kept, for the next start. An invalid value, or one the scheduler refuses, is an error: the config
// registry then rolls the config back, and the scheduler keeps the options it had.
Status apply_remote_io_scheduler_config_update();

// The part of apply_remote_io_scheduler_config_update() that builds the options from the configs and hands them to a
// running scheduler through `update`. Exposed for tests, which never run the process-wide scheduler.
using RemoteReadSchedulerUpdate = std::function<Status(const staros::starlet::fslib::RemoteReadSchedulerOptions&)>;
Status update_remote_io_scheduler(const RemoteReadSchedulerUpdate& update);

// The executor the remote I/O scheduler runs its grants on: a StarRocks ThreadPool of at most io_threads threads, which
// keeps no idle thread, so that an update of remote_read_io_threads resizes it. Exposed for tests.
StatusOr<std::shared_ptr<staros::starlet::fslib::RemoteReadExecutor>> new_remote_read_executor(int32_t io_threads);

#ifdef BE_TEST
void set_staros_worker_for_test(std::shared_ptr<StarOSWorker> worker);
std::shared_ptr<staros::starlet::Starlet> swap_starlet_for_test(std::shared_ptr<staros::starlet::Starlet> starlet);
#endif

} // namespace starrocks

#endif // USE_STAROS
