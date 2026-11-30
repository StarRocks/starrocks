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
#include <ctime>
#include <utility>

#include "exec/pipeline/adaptive/adaptive_fwd.h"
#include "exec/pipeline/group_execution/execution_group_fwd.h"
#include "exec/pipeline/operator.h"
#include "exec/pipeline/pipeline_fwd.h"
#include "exec/pipeline/source_operator.h"
#include "gutil/strings/substitute.h"

namespace starrocks {

class RuntimeState;

namespace pipeline {

class Pipeline {
public:
    Pipeline() = delete;
    Pipeline(uint32_t id, OpFactories op_factories, ExecutionGroupRawPtr execution_group);

    uint32_t get_id() const { return _id; }

    Operators create_operators(int32_t degree_of_parallelism, int32_t i) {
        Operators operators;
        for (const auto& factory : _op_factories) {
            operators.emplace_back(factory->create(degree_of_parallelism, i));
        }
        return operators;
    }
    void instantiate_drivers(RuntimeState* state);
    Drivers& drivers();
    const Drivers& drivers() const;
<<<<<<< HEAD:be/src/exec/pipeline/pipeline.h
    void count_down_driver(RuntimeState* state);
=======
    Drivers& mutable_drivers();
    bool is_drivers_prepared() const { return _drivers_prepared.load(std::memory_order_acquire); }
    void set_drivers_prepared(bool prepared) { _drivers_prepared.store(prepared, std::memory_order_release); }
    void on_driver_finished(RuntimeState* state) override;
>>>>>>> 6e947cd ([BugFix] Publish pipeline drivers after prepare to fix profile report SIGSEGV (#84680)):be/src/exec/runtime/pipeline.h
    void clear_drivers();

    SourceOperatorFactory* source_operator_factory() {
        DCHECK(!_op_factories.empty());
        return down_cast<SourceOperatorFactory*>(_op_factories[0].get());
    }
    const SourceOperatorFactory* source_operator_factory() const {
        DCHECK(!_op_factories.empty());
        return down_cast<SourceOperatorFactory*>(_op_factories[0].get());
    }
    OperatorFactory* sink_operator_factory() {
        DCHECK(!_op_factories.empty());
        return _op_factories[_op_factories.size() - 1].get();
    }
    size_t degree_of_parallelism() const;

    RuntimeProfile* runtime_profile() { return _runtime_profile.get(); }
    void setup_pipeline_profile(RuntimeState* runtime_state);
    void setup_drivers_profile(const DriverPtr& driver);

    Status prepare(RuntimeState* state) {
        for (auto& op : _op_factories) {
            RETURN_IF_ERROR(op->prepare(state));
        }
        return Status::OK();
    }
    void close(RuntimeState* state) {
        for (auto& op : _op_factories) {
            op->close(state);
        }
    }

    void acquire_runtime_filter(RuntimeState* state) {
        for (auto& op : _op_factories) {
            op->acquire_runtime_filter(state);
        }
    }

    std::string to_readable_string() const {
        std::stringstream ss;
        ss << "operator-chain: [";
        for (size_t i = 0; i < _op_factories.size(); ++i) {
            if (i == 0) {
                ss << _op_factories[i]->get_name();
            } else {
                ss << " -> " << _op_factories[i]->get_name();
            }
        }
        ss << "]";
        return ss.str();
    }

    // STREAM MV
    Status reset_epoch(RuntimeState* state);
    void count_down_epoch_finished_driver(RuntimeState* state);

    size_t output_amplification_factor() const;
    Event* pipeline_event() const { return _pipeline_event.get(); }

private:
    uint32_t _id = 0;
    std::shared_ptr<RuntimeProfile> _runtime_profile = nullptr;
    OpFactories _op_factories;
    Drivers _drivers;
    std::atomic<bool> _drivers_prepared{false};
    std::atomic<size_t> _num_finished_drivers = 0;

    EventPtr _pipeline_event;
    ExecutionGroupRawPtr _execution_group = nullptr;
    // STREAM MV
    std::atomic<size_t> _num_epoch_finished_drivers = 0;
};

} // namespace pipeline
} // namespace starrocks
