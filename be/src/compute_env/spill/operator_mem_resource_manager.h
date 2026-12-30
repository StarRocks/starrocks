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
#include <functional>
#include <memory>

#include "compute_env/spill/query_spill_manager.h"

namespace starrocks {
class RuntimeState;
} // namespace starrocks

namespace starrocks::spill {
enum MEM_RESOURCE {
    MEM_RESOURCE_DEFAULE_MEMORY = 0,
    MEM_RESOURCE_MID_MEMORY = 1,
    MEM_RESOURCE_LOW_MEMORY = 2,
};

class OperatorMemoryResourceManager {
public:
    ~OperatorMemoryResourceManager() noexcept { close(); }

    // The reservation of an operator until it has data. Shared with running_callback(), so it is thread-safe and
    // touches the QuerySpillManager only while there is something to release.
    class IdleReservation {
    public:
        IdleReservation(QuerySpillManager* query_spill_manager, size_t bytes);
        void release();

    private:
        QuerySpillManager* const _query_spill_manager;
        std::atomic_size_t _bytes;
    };

    class ResGuard {
    public:
        explicit ResGuard(OperatorMemoryResourceManager& manager) : _manager(manager) {}
        ~ResGuard() noexcept { reset(); }
        DISALLOW_COPY_AND_MOVE(ResGuard);
        void reset() noexcept;

        void inc_reserve_bytes(size_t bytes);
        void inc_spillable_operators();
        void mark_running();
        const std::shared_ptr<IdleReservation>& idle_reservation() const { return _idle_reservation; }

    private:
        size_t _reserved_bytes = 0;
        std::shared_ptr<IdleReservation> _idle_reservation;
        size_t _spill_operators = 0;
        OperatorMemoryResourceManager& _manager;
    };

    void prepare(QuerySpillManager* query_spill_manager, bool spillable, bool releaseable, size_t reserved_bytes);

    // Called when the operator starts to process data, more than once is fine.
    void mark_running() { _res_guard.mark_running(); }

    // Does the same as mark_running(), but may be called by any thread and after close(). For an operator whose data is
    // buffered by the drivers of another pipeline.
    std::function<void()> running_callback() const;

    void close();

    bool releaseable() const { return _releaseable && _performance_level < MEM_RESOURCE_LOW_MEMORY; }

    bool spillable() const { return _spillable; }

    bool enter_low_memory_mode();

    // For the current operator available memory (estimated value).
    static size_t compute_available_memory_bytes(const RuntimeState& runtime_state);

    QuerySpillManager* query_spill_manager() const { return _query_spill_manager; }

private:
    // performance level. Determine the execution mode and whether memory can be freed early
    // A higher performance level will allow the operator to execute with less memory, which will reduce performance
    int _performance_level = MEM_RESOURCE_DEFAULE_MEMORY;
    bool _spillable = false;
    bool _releaseable = false;
    QuerySpillManager* _query_spill_manager = nullptr;
    ResGuard _res_guard{*this};
};
} // namespace starrocks::spill
