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

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>

namespace google::protobuf {
class Closure;
} // namespace google::protobuf

namespace starrocks {

// What this node still has to finish besides the queries it is running. The node reports these counts to FE with
// its resource usage, where they tell when a decommissioning compute node has nothing left to do, and exports them
// as gauges so that an operator can see what a node is still busy with.
class NodeWorkload {
public:
    // Counts owned by modules that the agent must not depend on. The process startup code installs them.
    struct Sources {
        // Loads in progress: open load channels, stream loads, transaction stream loads and routine load tasks.
        std::function<int64_t()> num_running_loads;
        // Query results that a client still has to fetch from this node.
        std::function<int64_t()> num_unfetched_query_results;
        // Work that a background task left behind to finish after it answered FE, such as deleting the files of
        // the transaction logs it applied. It is part of num_running_background_tasks().
        std::function<int64_t()> num_deferred_background_tasks;
    };

    static NodeWorkload* instance();

    void set_sources(Sources sources);
    // Returns only after every call into the sources has returned, so what they read can be destroyed afterwards.
    void clear_sources();

    // nullopt while no source is installed. The count is unknown then, which is not the same as zero.
    std::optional<int64_t> num_running_loads() const;
    std::optional<int64_t> num_unfetched_query_results() const;

    // Work sent by FE that has not finished: the agent tasks that are registered, the RPCs counted by
    // track_background_rpc(), and what such tasks deferred if a source for it is installed.
    int64_t num_running_background_tasks() const;

    // Counts an RPC that does work on behalf of FE from now until its response closure has run. Returns the closure
    // to use in place of |done|: it runs |done|, which may be null, and only then takes the RPC out of the count.
    // The returned closure must be run exactly once and deletes itself.
    google::protobuf::Closure* track_background_rpc(google::protobuf::Closure* done);
    int64_t num_running_background_rpcs() const { return _num_running_background_rpcs.load(); }

private:
    mutable std::mutex _sources_lock;
    Sources _sources;
    std::atomic<int64_t> _num_running_background_rpcs{0};
};

} // namespace starrocks
