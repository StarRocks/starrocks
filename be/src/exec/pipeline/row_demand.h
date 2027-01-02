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

#include "exec_primitive/pipeline/primitives/pipeline_observer.h"

namespace starrocks::pipeline {

// How many more rows an operator downstream can use before it finishes, e.g. a DISTINCT ... LIMIT that still needs
// `remaining` keys. Operators upstream that batch rows (a local shuffle, ChunkAccumulate) would otherwise hold back
// exactly the rows it waits for until a batch fills up or their input ends. Every such holder counts the rows it
// holds here, and all of them release what they hold once the rows held together could meet the demand: the rows
// needed may be spread over several holders. The operators between a holder and the consumer must not turn one row
// into several, or the demand only delays the release, as it does without one.
//
// Built while the pipelines are built, bound to the consumer's counter before any operator runs.
class RowDemand {
public:
    // `changed` must be notified whenever `remaining` goes down without reaching 0; the holders observe it.
    void bind(const std::atomic<int64_t>* remaining, Observable* changed) {
        _remaining = remaining;
        _changed = changed;
    }
    bool bound() const { return _remaining != nullptr; }

    // The holders add their observers to it.
    Observable* changed() const { return _changed; }

    // Whether the rows held could be all that the consumer still needs. It stays so until the consumer's count
    // changes: the rows one holder releases are no longer held, but until they reach the consumer the other holders
    // may still hold the rest of what it needs.
    bool met() const {
        if (_remaining == nullptr) {
            return false;
        }
        const int64_t remaining = _remaining->load(std::memory_order_relaxed);
        if (remaining <= 0) {
            return false;
        }
        if (_met_at_remaining.load(std::memory_order_relaxed) == remaining) {
            return true;
        }
        if (_held.load(std::memory_order_relaxed) >= remaining) {
            _met_at_remaining.store(remaining, std::memory_order_relaxed);
            return true;
        }
        return false;
    }

    // Counts `delta` more rows held (fewer if negative). Returns whether the rows held just came to meet the
    // demand, so that the caller wakes every holder with notify_holders(), outside any lock.
    bool add_held(int64_t delta) {
        if (_remaining == nullptr || delta == 0) {
            return false;
        }
        const int64_t after = _held.fetch_add(delta, std::memory_order_relaxed) + delta;
        if (delta < 0) {
            return false;
        }
        const int64_t remaining = _remaining->load(std::memory_order_relaxed);
        if (remaining <= 0 || after < remaining || after - delta >= remaining) {
            return false;
        }
        _met_at_remaining.store(remaining, std::memory_order_relaxed);
        return true;
    }

    // A reschedule, not a source event: a holder between a driver's source and sink (ChunkAccumulate) does not
    // change what the source reports, and the event scheduler only re-checks a driver's source on a source event.
    void notify_holders() {
        if (_changed != nullptr) {
            _changed->notify_reschedule_observers();
        }
    }

private:
    const std::atomic<int64_t>* _remaining = nullptr;
    Observable* _changed = nullptr;
    std::atomic<int64_t> _held{0};
    // The consumer's count when the rows held last met it.
    mutable std::atomic<int64_t> _met_at_remaining{0};
};

} // namespace starrocks::pipeline
