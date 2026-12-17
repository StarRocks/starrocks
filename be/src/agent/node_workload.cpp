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

#include "agent/node_workload.h"

#include <google/protobuf/stubs/callback.h>

#include <utility>

#include "agent/task_signatures_manager.h"

namespace starrocks {

namespace {

class CountedClosure final : public google::protobuf::Closure {
public:
    CountedClosure(std::atomic<int64_t>* counter, google::protobuf::Closure* done) : _counter(counter), _done(done) {
        _counter->fetch_add(1);
    }

    void Run() override {
        if (_done != nullptr) {
            _done->Run();
        }
        // Only now: an RPC that is counted for a moment too long delays nothing, whereas one that is not counted
        // while its response is still being sent could make the node look idle.
        _counter->fetch_sub(1);
        delete this;
    }

private:
    std::atomic<int64_t>* const _counter;
    google::protobuf::Closure* const _done;
};

} // namespace

NodeWorkload* NodeWorkload::instance() {
    // Never destroyed: a closure returned by track_background_rpc() may run during process exit.
    static auto* instance = new NodeWorkload();
    return instance;
}

void NodeWorkload::set_sources(Sources sources) {
    std::lock_guard l(_sources_lock);
    _sources = std::move(sources);
}

void NodeWorkload::clear_sources() {
    std::lock_guard l(_sources_lock);
    _sources = Sources();
}

std::optional<int64_t> NodeWorkload::num_running_loads() const {
    std::lock_guard l(_sources_lock);
    if (!_sources.num_running_loads) {
        return std::nullopt;
    }
    return _sources.num_running_loads();
}

std::optional<int64_t> NodeWorkload::num_unfetched_query_results() const {
    std::lock_guard l(_sources_lock);
    if (!_sources.num_unfetched_query_results) {
        return std::nullopt;
    }
    return _sources.num_unfetched_query_results();
}

int64_t NodeWorkload::num_running_background_tasks() const {
    // A task defers work while it is still counted itself, so its own count is read before the deferred one:
    // read the other way round, a task that defers and finishes in between would be missed in both.
    int64_t count = static_cast<int64_t>(count_registered_tasks()) + num_running_background_rpcs();
    std::lock_guard l(_sources_lock);
    if (_sources.num_deferred_background_tasks) {
        count += _sources.num_deferred_background_tasks();
    }
    return count;
}

google::protobuf::Closure* NodeWorkload::track_background_rpc(google::protobuf::Closure* done) {
    return new CountedClosure(&_num_running_background_rpcs, done);
}

} // namespace starrocks
