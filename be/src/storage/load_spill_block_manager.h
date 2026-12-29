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

#include "exec/spill/block_manager.h"
#include "exec/spill/dir_manager.h"
#include "exec/spill/input_stream.h"
#include "fmt/format.h"
#include "storage/lake/location_provider.h"
#include "util/threadpool.h"

namespace starrocks {

class ThreadPoolToken;

class LoadSpillBlockMergeExecutor {
public:
    LoadSpillBlockMergeExecutor() {}
    ~LoadSpillBlockMergeExecutor() {}
    Status init();

    ThreadPool* get_thread_pool() { return _merge_pool.get(); }
    Status refresh_max_thread_num();

    std::unique_ptr<ThreadPoolToken> create_token();

    std::unique_ptr<ThreadPoolToken> create_tablet_internal_parallel_merge_token();

private:
    // The _merge_pool is used for executing merge tasks at the tablet level.
    // For large tablets, tasks within a single tablet are further subdivided,
    // and the _tablet_internal_parallel_merge_pool is responsible for executing
    // these internal-tablet sub-tasks.
    //
    // The reason these two thread pools are not unified is that tasks in _merge_pool
    // depend on the completion of tasks in _tablet_internal_parallel_merge_pool.
    // Merging them into a single pool would create a circular dependency,
    // leading to potential deadlocks.
    std::unique_ptr<ThreadPool> _merge_pool;
    // ThreadPool for internal-tablet parallel merge
    std::unique_ptr<ThreadPool> _tablet_internal_parallel_merge_pool;
};

// Wrapper for block group with slot index for parallel flush ordering
// When parallel flush is enabled, multiple memtables flush concurrently to block groups.
// The slot_idx preserves the original submission order so that blocks can be merged
// in the correct sequence, ensuring data consistency and version ordering.
struct BlockGroupPtrWithSlot {
    spill::BlockGroupPtr block_group;
    // Slot index assigned when the memtable flush task was submitted.
    // Used to sort block groups before merging to restore original order.
    int64_t slot_idx = -1;
};

class LoadSpillBlockContainer {
public:
    void append_block(spill::BlockGroup* block_group, const spill::BlockPtr& block);
    spill::BlockGroup* create_block_group(int64_t slot_idx);
    // Drop a group and its blocks, so that no merge reads them.
    void remove_block_group(const spill::BlockGroup* block_group);
    bool empty();
    // No thread safe, UT only
    spill::BlockPtr get_block(size_t gid, size_t bid);
    std::vector<BlockGroupPtrWithSlot>& block_groups() { return _block_groups; }
    std::mutex* block_groups_mutex() { return &_mutex; }
    size_t total_bytes() const { return _total_bytes; }

private:
    // Mutex for the container.
    std::mutex _mutex;
    // Blocks generated when loading. Each block group contains multiple blocks which are ordered.
    std::vector<BlockGroupPtrWithSlot> _block_groups;
    // total groups bytes
    size_t _total_bytes = 0;
};

class LoadSpillBlockManager {
public:
    // |enable_flat_layout| selects the Lake flat-layout mode (see lake::kLoadSpillTxnsDirectoryName
    // for the full schema). It bundles three coupled behaviors that always travel together:
    //   (a) write under load_spill_txns/ instead of load_spill/;
    //   (b) inject the "<txn_id_hex>_<load_id>_<frag_id>_<seq>" name prefix;
    //   (c) skip per-file deletion on release (reclaimed by merge hot-delete + vacuum_full).
    // Requires non-zero |txn_id|. When false, falls back to the legacy <root>/load_spill/
    // layout used by non-Lake callers (e.g. SpillPartitionChunkWriter).
    LoadSpillBlockManager(const TUniqueId& load_id, const TUniqueId& fragment_instance_id,
                          const std::string& remote_spill_path, std::shared_ptr<FileSystem> fs,
                          bool enable_flat_layout = false, int64_t txn_id = 0)
            : _load_id(load_id),
              _fragment_instance_id(fragment_instance_id),
              _fs(std::move(fs)),
              _enable_flat_layout(enable_flat_layout),
              _txn_id(txn_id) {
        if (enable_flat_layout) {
            DCHECK(txn_id != 0) << "flat layout mode requires non-zero txn_id";
            _remote_spill_path = remote_spill_path + "/" + lake::kLoadSpillTxnsDirectoryName;
        } else {
            _remote_spill_path = remote_spill_path + "/" + lake::kLoadSpillDirectoryName;
        }
    }

    // Default destructor.
    ~LoadSpillBlockManager();

    // Initializes the LoadSpillBlockManager.
    Status init();

    bool is_initialized() const { return _initialized; }

    // Delete the remote spill parent directory (e.g. <remote_spill_path>/<load_id>).
    // Called in destructor after all spill blocks have been released, so that individual
    // container destructors only delete their own files and this method cleans up the directory.
    Status clear_parent_path();

    // acquire Block from BlockManager
    StatusOr<spill::BlockPtr> acquire_block(size_t block_size, bool force_remote = false);
    // return Block to BlockManager
    Status release_block(spill::BlockPtr block);

    spill::BlockManager* block_manager() { return _block_manager.get(); }
    LoadSpillBlockContainer* block_container() { return _block_container.get(); }

    bool has_spill_block() const { return _block_container != nullptr && !_block_container->empty(); }

    const TUniqueId& load_id() const { return _load_id; }

    const TUniqueId& fragment_instance_id() const { return _fragment_instance_id; }

    size_t total_bytes() const { return _block_container ? _block_container->total_bytes() : 0; }

private:
    TUniqueId _load_id;                                        // Unique ID for the load.
    TUniqueId _fragment_instance_id;                           // Unique ID for the fragment instance.
    std::string _remote_spill_path;                            // Path for remote spill storage.
    std::shared_ptr<FileSystem> _fs;                           // File system for remote storage.
    std::unique_ptr<spill::DirManager> _remote_dir_manager;    // Manager for remote directories.
    std::unique_ptr<spill::BlockManager> _block_manager;       // Manager for blocks.
    std::unique_ptr<LoadSpillBlockContainer> _block_container; // Container for blocks.
    bool _initialized = false;                                 // Whether the manager is initialized.
    bool _enable_flat_layout = false;                          // Lake-write flat layout mode.
    int64_t _txn_id = 0;                                       // Lake write txn id; 0 for non-Lake callers.
};

} // namespace starrocks
