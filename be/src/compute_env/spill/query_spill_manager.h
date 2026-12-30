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

#include <algorithm>
#include <atomic>
#include <memory>

#include "common/config_exec_flow_fwd.h"
#include "compute_env/spill/global_spill_manager.h"
#include "compute_env/spill/log_block_manager.h"
#include "gen_cpp/Types_types.h"

namespace starrocks {
class TQueryOptions;
}

namespace starrocks::spill {
class QuerySpillManager {
public:
    QuerySpillManager(const TUniqueId& uid, GlobalSpillManager* global_spill_manager, DirManager* spill_dir_mgr)
            : _uid(uid), _global_spill_manager(global_spill_manager), _spill_dir_mgr(spill_dir_mgr) {}

    Status init_block_manager(const TQueryOptions& query_options);

    void increase_spillable_operators() { _global_spill_manager->increase_spillable_operators(); }
    void decrease_spillable_operators() { _global_spill_manager->decrease_spillable_operators(); }

    void inc_reserve_bytes(size_t bytes) { _global_spill_manager->inc_reserve_bytes(bytes); }
    void dec_reserve_bytes(size_t bytes) { _global_spill_manager->dec_reserve_bytes(bytes); }
    // The part of the reserved bytes that belongs to operators that have not processed any data yet.
    void inc_idle_reserve_bytes(size_t bytes) { _idle_reserved_bytes += bytes; }
    void dec_idle_reserve_bytes(size_t bytes) { _idle_reserved_bytes -= bytes; }

    // The bytes reserved by all queries of this process, without the idle operators of this query. All operators are
    // prepared at once but run one after another, so a query with many operators would otherwise see many times the
    // memory limit reserved and be in low-memory mode from the start even when it runs alone.
    size_t spill_expected_reserved_bytes() const {
        if (_global_spill_manager == nullptr) {
            return 0;
        }
        // The switch is checked only here and not where the idle bytes are counted, so it can change at any time.
        const size_t idle_bytes = config::enable_spill_delayed_low_memory_mode ? _idle_reserved_bytes.load() : 0;
        const size_t reserved_bytes = _global_spill_manager->spill_expected_reserved_bytes();
        return reserved_bytes - std::min(reserved_bytes, idle_bytes);
    }

    BlockManager* block_manager() const { return _block_manager.get(); }

private:
    Status init_local_block_manager();

    TUniqueId _uid;
    std::unique_ptr<BlockManager> _block_manager;
    std::unique_ptr<DirManager> _remote_dir_manager;
    GlobalSpillManager* _global_spill_manager = nullptr;
    DirManager* _spill_dir_mgr = nullptr;
    std::atomic_size_t _idle_reserved_bytes = 0;
};
} // namespace starrocks::spill
