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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>

#include "common/statusor.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"

namespace starrocks::pipeline {

class MorselQueue;

/// MorselQueueFactory.
class MorselQueueFactory {
public:
    virtual ~MorselQueueFactory() = default;

    virtual MorselQueue* create(int driver_sequence) = 0;
    virtual size_t size() const = 0;
    virtual size_t num_original_morsels() const = 0;

    virtual bool is_shared() const = 0;
    virtual bool could_local_shuffle() const = 0;

    virtual Status append_morsels(int driver_seq, Morsels&& morsels);
    virtual StatusOr<int> next_driver_seq();
    virtual bool enable_random_append_split_morsel() const { return false; }
    virtual void add_split_source_morsels(int64_t count) {}
    virtual void set_has_more_scan_ranges(bool v) {}
    virtual Status mark_split_source_morsel_finished();
    // With random-append split morsels: appends a split morsel to the queue of a driver that may still read it, and
    // hands the morsel back if every queue is closed.
    virtual StatusOr<MorselPtr> append_split_morsel(MorselPtr&& morsel);
    // With random-append split morsels: closes the queue of a finishing driver, which reads no more morsels, so that
    // no morsel is appended to it anymore, and takes the morsels left in it.
    virtual Morsels close_queue(int driver_seq);
    virtual bool reach_limit() const { return false; }
};

using MorselQueueFactoryPtr = std::unique_ptr<MorselQueueFactory>;
using MorselQueueFactoryMap = std::unordered_map<int32_t, MorselQueueFactoryPtr>;

} // namespace starrocks::pipeline
