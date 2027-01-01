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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/runtime/mem_tracker.h

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <atomic>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>

#include "base/concurrency/spinlock.h"
#include "base/metrics.h"
#include "common/runtime_profile.h"
#include "common/status.h"

namespace starrocks {

class MemTracker;

/// A MemTracker tracks memory consumption; it contains an optional limit
/// and can be arranged into a tree structure such that the consumption tracked
/// by a MemTracker is also tracked by its ancestors.
///
/// We use a five-level hierarchy of mem trackers: process, pool, query, fragment
/// instance. Specific parts of the fragment (exec nodes, sinks, etc) will add a
/// fifth level when they are initialized. This function also initializes a user
/// function mem tracker (in the fifth level).
///
/// By default, memory consumption is tracked via calls to Consume()/Release(), either to
/// the tracker itself or to one of its descendents. Alternatively, a consumption metric
/// can specified, and then the metric's value is used as the consumption rather than the
/// tally maintained by Consume() and Release(). Process memory is tracked separately
/// because allocator-retained memory may make process usage higher than the computed
/// total memory.
//
/// GcFunctions can be attached to a MemTracker in order to free up memory if the limit is
/// reached. If LimitExceeded() is called and the limit is exceeded, it will first call
/// the GcFunctions to try to free memory and recheck the limit. For example, the process
/// tracker can have a GcFunction that releases unused memory, so this will be called
/// before the process limit is reported as exceeded. GcFunctions are
/// called in the order they are added, so expensive functions should be added last.
/// GcFunctions are called with a global lock held, so should be non-blocking and not
/// call back into MemTrackers, except to release memory.
//
/// This class is thread-safe.

enum class MemTrackerType {
    NO_SET,
    PROCESS,
    QUERY,
    QUERY_POOL,
    LOAD,
    CONSISTENCY,
    COMPACTION_TASK,
    COMPACTION,
    SCHEMA_CHANGE_TASK,
    SCHEMA_CHANGE,
    RESOURCE_GROUP,
    RESOURCE_GROUP_SHARED_MEMORY_POOL,
    RESOURCE_GROUP_BIG_QUERY,
    JEMALLOC,
    PASSTHROUGH,
    BRPC_IOBUF,
    CONNECTOR_SCAN,
    METADATA,
    TABLET_METADATA,
    ROWSET_METADATA,
    SEGMENT_METADATA,
    COLUMN_METADATA,
    TABLET_SCHEMA,
    SEGMENT_ZONEMAP,
    SHORT_KEY_INDEX,
    COLUMN_ZONEMAP_INDEX,
    ORDINAL_INDEX,
    BITMAP_INDEX,
    BLOOM_FILTER_INDEX,
    PAGE_CACHE,
    JIT_CACHE,
    UPDATE,
    CLONE,
    DATACACHE,
    REPLICATION,
    ROWSET_UPDATE_STATE,
    INDEX_CACHE,
    DEL_VEC_CACHE,
    COMPACTION_STATE,
    BUILTIN_INVERTED_INDEX,
    VECTOR_INDEX,
    JVM,
    WASM_UDF
};

class MemTracker {
public:
    // I want to get a snapshot of the mem_tracker, but don't want to copy all the field of MemTracker.
    // SimpleItem contains the most important field of MemTracker.
    // Current this is only used for list_mem_usage
    // TODO: use a better name?
    struct SimpleItem {
        std::string label;
        size_t level = 0;
        int64_t limit = 0;
        int64_t cur_consumption = 0;
        int64_t peak_consumption = 0;
        std::vector<SimpleItem*> childs;
        SimpleItem* parent = nullptr;

        std::string debug_string() const {
            std::stringstream ss;
            ss << "{";
            ss << R"("label:")" << label << "\",";
            ss << R"("level:")" << level << "\",";
            ss << R"("limit:")" << limit << "\",";
            ss << R"("cur_mem_usage:")" << cur_consumption << "\",";
            ss << R"("peak_mem_usage:")" << peak_consumption << "\",";
            ss << R"("child":[)";
            for (size_t i = 0; i < childs.size(); i++) {
                if (i != 0) {
                    ss << ",";
                }
                ss << childs[i]->debug_string();
            }
            ss << "]}";
            return ss.str();
        }
    };

    static void init_type_label_map();

    static std::vector<std::pair<MemTrackerType, std::string>>& mem_types();
    static std::string type_to_label(MemTrackerType type);
    static MemTrackerType label_to_type(const std::string& label);

    /// 'byte_limit' < 0 means no limit
    /// 'label' is the label used in the usage string (LogUsage())
    /// If 'auto_unregister' is true, never call unregister_from_parent().
    /// If 'log_usage_if_zero' is false, this tracker (and its children) will not be included
    /// in LogUsage() output if consumption is 0.
    explicit MemTracker(int64_t byte_limit = -1, std::string label = std::string(), MemTracker* parent = nullptr);

    explicit MemTracker(MemTrackerType type, int64_t byte_limit = -1, std::string label = std::string(),
                        MemTracker* parent = nullptr);

    /// C'tor for tracker for which consumption counter is created as part of a profile.
    /// The counter is created with name COUNTER_NAME.
    explicit MemTracker(RuntimeProfile* profile, std::tuple<bool, bool, bool> attaching_info = {true, true, true},
                        const std::string& counter_name_prefix = std::string(), int64_t byte_limit = -1,
                        std::string label = std::string(), MemTracker* parent = nullptr);

    void set_level(int32_t level) { _level = level; }
    int32_t get_level() const { return _level; }

    ~MemTracker();

    // Removes this tracker from _parent->_child_trackers.
    void unregister_from_parent() {
        DCHECK(_parent != nullptr);
        std::lock_guard<std::mutex> l(_parent->_child_trackers_lock);
        _parent->_child_trackers.erase(_child_tracker_it);
        _child_tracker_it = _parent->_child_trackers.end();
    }

    // used for single mem_tracker
    void set(int64_t bytes) { _consumption->set(bytes); }

    void update_allocation(int64_t bytes) {
        if (bytes <= 0) return;
        for (auto* tracker : _all_trackers) {
            COUNTER_UPDATE(tracker->_allocation, bytes);
        }
    }

    void update_deallocation(int64_t bytes) {
        if (bytes <= 0) return;
        for (auto* tracker : _all_trackers) {
            COUNTER_UPDATE(tracker->_deallocation, bytes);
        }
    }

    void consume(int64_t bytes) {
        if (bytes == 0) {
            return;
        }
        for (auto* tracker : _all_trackers) {
            tracker->_consumption->add(bytes);
        }
    }

    // Reclassify live memory without changing any shared ancestor (in particular process).
    // The two tracker paths are immutable. Their common suffix must not be debited/credited,
    // even temporarily: concurrent limit checks observe those counters.
    void transfer_to(MemTracker* dst, int64_t bytes) {
        DCHECK(dst != nullptr);
        DCHECK_GE(bytes, 0);
        size_t src_end = _all_trackers.size();
        size_t dst_end = dst->_all_trackers.size();
        while (src_end > 0 && dst_end > 0 && _all_trackers[src_end - 1] == dst->_all_trackers[dst_end - 1]) {
            --src_end;
            --dst_end;
        }
        for (size_t i = 0; i < src_end; ++i) {
            _all_trackers[i]->_consumption->add(-bytes);
        }
        for (size_t i = 0; i < dst_end; ++i) {
            dst->_all_trackers[i]->_consumption->add(bytes);
        }
    }

    // the function can be used to transform memory stats from process mem_tracker to child mem_tracker
    void consume_without_root(int64_t bytes) {
        if (bytes == 0) {
            return;
        }
        for (size_t i = 0; i < _all_trackers.size() - 1; i++) {
            _all_trackers[i]->_consumption->add(bytes);
        }
    }

    void release_without_root() { return release_without_root(consumption()); }

    SimpleItem* get_snapshot(ObjectPool* pool, size_t upper_level) const {
        return _get_snapshot_internal(pool, nullptr, upper_level);
    }

    /// Increases consumption of this tracker and its ancestors by 'bytes' only if
    /// they can all consume 'bytes'. If this brings any of them over, none of them
    /// are updated.
    /// Returns nullptr if the try succeeded, otherwise return the tracker that failed.
    WARN_UNUSED_RESULT
    MemTracker* try_consume(int64_t bytes) {
        if (UNLIKELY(bytes <= 0)) return nullptr;
        int64_t i;
        // Walk the tracker tree top-down.
        for (i = _all_trackers.size() - 1; i >= 0; --i) {
            MemTracker* tracker = _all_trackers[i];
            const int64_t limit = tracker->limit();
            if (limit < 0) {
                tracker->_consumption->add(bytes); // No limit at this tracker.
            } else {
                if (LIKELY(tracker->_consumption->try_add(bytes, limit))) {
                    continue;
                } else {
                    // Failed for this mem tracker. Roll back the ones that succeeded.
                    for (int64_t j = _all_trackers.size() - 1; j > i; --j) {
                        _all_trackers[j]->_consumption->add(-bytes);
                    }
                    return tracker;
                }
            }
        }
        // Everyone succeeded, return.
        DCHECK_EQ(i, -1);
        return nullptr;
    }

    /// Reclassifies already allocated process memory to this tracker and its non-root ancestors. The root tracker is
    /// not incremented because allocator hooks have already charged the physical allocation there. An already
    /// exceeded root still rejects new ownership.
    WARN_UNUSED_RESULT
    MemTracker* try_consume_without_root(int64_t bytes) {
        if (UNLIKELY(bytes <= 0)) return nullptr;
        if (UNLIKELY(_all_trackers.empty())) {
            return this;
        }

        MemTracker* root = _all_trackers.back();
        if (UNLIKELY(root->type() != MemTrackerType::PROCESS)) {
            return root;
        }
        if (UNLIKELY(root->limit_exceeded())) {
            return root;
        }

        int64_t i;
        // Walk the non-root tracker chain top-down.
        for (i = static_cast<int64_t>(_all_trackers.size()) - 2; i >= 0; --i) {
            MemTracker* tracker = _all_trackers[i];
            const int64_t limit = tracker->limit();
            const int64_t effective_limit = limit < 0 ? std::numeric_limits<int64_t>::max() : limit;
            if (LIKELY(tracker->_consumption->try_add(bytes, effective_limit))) {
                continue;
            } else {
                // Roll back only the non-root ancestors updated by this call.
                for (int64_t j = static_cast<int64_t>(_all_trackers.size()) - 2; j > i; --j) {
                    _all_trackers[j]->_consumption->add(-bytes);
                }
                return tracker;
            }
        }
        DCHECK_EQ(i, -1);
        return nullptr;
    }

    // Attempts to consume `bytes` memory from all trackers in the hierarchy.
    WARN_UNUSED_RESULT
    MemTracker* try_consume_with_limited(int64_t bytes, size_t shared_reserve_bytes) {
        if (UNLIKELY(bytes <= 0)) return nullptr;
        int64_t i;
        for (i = _all_trackers.size() - 1; i >= 0; --i) {
            MemTracker* tracker = _all_trackers[i];
            int64_t limit = tracker->reserve_limit();
            if (limit < 0) {
                limit = tracker->limit();
            }

            if (limit < 0) {
                DCHECK_EQ(limit, -1);
                tracker->_consumption->add(bytes);
            } else {
                // If this tracker is not shared, ignore shared_reserve_bytes
                size_t reserve = !tracker->is_shared() ? 0 : shared_reserve_bytes;
                // Adjust limit to account for reserved memory
                int64_t adjusted_limit = limit - reserve;
                if (adjusted_limit < 0) {
                    adjusted_limit = 0;
                }
                // Try to consume memory under the adjusted limit
                if (LIKELY(tracker->_consumption->try_add(bytes, adjusted_limit))) {
                    continue;
                } else {
                    // fail to consume, roll back
                    for (int64_t j = _all_trackers.size() - 1; j > i; --j) {
                        _all_trackers[j]->_consumption->add(-bytes);
                    }
                    return tracker;
                }
            }
        }
        DCHECK_EQ(i, -1);
        return nullptr;
    }

    // Checks if there is still available memory above the reserved amount for all trackers.
    bool has_enough_reserved_memory(size_t shared_reserve_bytes) const {
        for (int64_t i = _all_trackers.size() - 1; i >= 0; --i) {
            const MemTracker* tracker = _all_trackers[i];
            int64_t limit = tracker->reserve_limit();
            if (limit < 0) {
                limit = tracker->limit();
            }

            // Unlimited tracker, always has enough memory
            if (limit < 0) {
                DCHECK_EQ(limit, -1);
                continue;
            }

            // If tracker is not shared, ignore reserve
            size_t reserve = !tracker->is_shared() ? 0 : shared_reserve_bytes;
            int64_t adjusted_limit = limit - reserve;
            if (adjusted_limit < 0) adjusted_limit = 0;

            // Check if current consumption has already exceeded adjusted limit
            if (tracker->_consumption->current_value() > adjusted_limit) {
                return false;
            }
        }

        return true;
    }

    /// Decreases consumption of this tracker and its ancestors by 'bytes'.
    void release(int64_t bytes) {
        if (bytes == 0) {
            return;
        }
        for (auto* tracker : _all_trackers) {
            tracker->_consumption->add(-bytes);
        }
    }

    void release_without_root(int64_t bytes) {
        if (bytes == 0 || _all_trackers.empty()) {
            return;
        }

        for (size_t i = 0; i < _all_trackers.size() - 1; i++) {
            _all_trackers[i]->_consumption->add(-bytes);
        }
    }

    // Returns true if a valid limit of this tracker or one of its ancestors is exceeded.
    bool any_limit_exceeded() {
        for (auto& _limit_tracker : _limit_trackers) {
            if (_limit_tracker->limit_exceeded()) {
                return true;
            }
        }
        return false;
    }

    // Return limit exceeded tracker or null
    MemTracker* find_limit_exceeded_tracker() const {
        for (auto& _limit_tracker : _limit_trackers) {
            if (_limit_tracker->limit_exceeded()) {
                return _limit_tracker;
            }
        }
        return nullptr;
    }

    bool limit_exceeded() const {
        const int64_t limit = this->limit();
        return limit >= 0 && limit < consumption();
    }

    bool limit_exceeded_by_ratio(int64_t ratio) const {
        const int64_t limit = this->limit();
        return limit >= 0 && (limit * ratio / 100) < consumption();
    }

    bool limit_exceeded_precheck(int64_t consume) const {
        const int64_t limit = this->limit();
        return limit >= 0 && limit < consumption() + consume;
    }

    bool any_limit_exceeded_precheck(int64_t consume) const {
        for (auto& _limit_tracker : _limit_trackers) {
            if (_limit_tracker->limit_exceeded_precheck(consume)) {
                return true;
            }
        }
        return false;
    }

    // The limit may be changed at runtime while other threads are consuming. Switching between limited (>= 0)
    // and unlimited (< 0) is not reflected in _limit_trackers of descendants, which is built at construction.
    void set_limit(int64_t limit) { _limit.store(limit, std::memory_order_relaxed); }

    int64_t limit() const { return _limit.load(std::memory_order_relaxed); }

    bool has_limit() const { return limit() >= 0; }

    void set_reserve_limit(int64_t reserve_limit) { _reserve_limit = reserve_limit; }

    int64_t reserve_limit() const { return _reserve_limit; }

    const std::string& label() const { return _label; }

    /// Returns the lowest limit for this tracker and its ancestors. Returns
    /// -1 if there is no limit.
    int64_t lowest_limit() const {
        if (_limit_trackers.empty()) return -1;
        int64_t v = std::numeric_limits<int64_t>::max();
        for (auto _limit_tracker : _limit_trackers) {
            DCHECK(_limit_tracker->has_limit());
            v = std::min(v, _limit_tracker->limit());
        }
        return v;
    }

    int64_t consumption() const { return _consumption->current_value(); }

    int64_t peak_consumption() const { return COUNTER_VALUE(_consumption); }
    int64_t allocation() const { return COUNTER_VALUE(_allocation); }
    int64_t deallocation() const { return COUNTER_VALUE(_deallocation); }

    MemTracker* parent() const { return _parent; }

    Status check_mem_limit(const std::string& msg) const;

    std::string err_msg(const std::string& msg, std::string_view fragment_instance_id = "") const;

    static const std::string PEAK_MEMORY_USAGE;
    static const std::string ALLOCATED_MEMORY_USAGE;
    static const std::string DEALLOCATED_MEMORY_USAGE;

    std::string debug_string() {
        std::stringstream msg;
        msg << "limit: " << limit() << "; "
            << "reserve_limit: " << _reserve_limit << "; "
            << "consumption: " << _consumption->current_value() << "; "
            << "allocation: " << COUNTER_VALUE(_allocation) << "; "
            << "deallocation: " << COUNTER_VALUE(_deallocation) << "; "
            << "label: " << _label << "; "
            << "all tracker size: " << _all_trackers.size() << "; "
            << "limit trackers size: " << _limit_trackers.size() << "; "
            << "parent is null: " << ((_parent == nullptr) ? "true" : "false") << "; ";
        return msg.str();
    }

    // no any memory allocate
    size_t debug_string(char* dst, size_t max_length) {
        return snprintf(dst, max_length, "tracker:%s consumption: %" PRId64 "\n", _label.c_str(),
                        static_cast<int64_t>(_consumption->current_value()));
    }

    MemTrackerType type() const { return _type; }

    std::list<MemTracker*> _child_trackers;

    std::list<MemTracker*> getChild() { return _child_trackers; }

    bool is_shared() const {
        return _type == MemTrackerType::PROCESS || _type == MemTrackerType::QUERY_POOL ||
               _type == MemTrackerType::RESOURCE_GROUP || _type == MemTrackerType::RESOURCE_GROUP_SHARED_MEMORY_POOL;
    }

private:
    // Walks the MemTracker hierarchy and populates _all_trackers and _limit_trackers
    void Init();

    // Adds tracker to _child_trackers
    void add_child_tracker(MemTracker* tracker) {
        std::lock_guard<std::mutex> l(_child_trackers_lock);
        tracker->_child_tracker_it = _child_trackers.insert(_child_trackers.end(), tracker);
    }

    SimpleItem* _get_snapshot_internal(ObjectPool* pool, SimpleItem* parent, size_t upper_level) const;

    MemTrackerType _type{MemTrackerType::NO_SET};

    int32_t _level = 1;
    std::atomic<int64_t> _limit; // in bytes
    int64_t _reserve_limit = -1; // only used in spillable query

    std::string _label;
    MemTracker* _parent;

    /// in bytes; not owned
    RuntimeProfile::HighWaterMarkCounter* _consumption = nullptr;
    std::unique_ptr<RuntimeProfile::HighWaterMarkCounter> _local_consumption_holder;

    /// in bytes; not owned. Only record allocation but ignore deallocation
    /// And for sake of performance, it can only be updated through `update_allocation`
    RuntimeProfile::Counter* _allocation = nullptr;
    std::unique_ptr<RuntimeProfile::Counter> _local_allocation_holder;

    /// in bytes; not owned. Only record deallocation but ignore allocation
    /// And for sake of performance, it can only be updated through `update_deallocation`
    RuntimeProfile::Counter* _deallocation = nullptr;
    std::unique_ptr<RuntimeProfile::Counter> _local_deallocation_holder;

    std::vector<MemTracker*> _all_trackers;   // this tracker plus all of its ancestors
    std::vector<MemTracker*> _limit_trackers; // _all_trackers with valid limits

    // All the child trackers of this tracker. Used for error reporting only.
    // i.e., Updating a parent tracker does not update the children.
    mutable std::mutex _child_trackers_lock;
    // Iterator into _parent->_child_trackers for this object. Stored to have O(1)
    // remove.
    std::list<MemTracker*>::iterator _child_tracker_it;
};

#define MEM_TRACKER_SAFE_CONSUME(mem_tracker, mem_bytes) \
    if (LIKELY((mem_tracker) != nullptr)) {              \
        (mem_tracker)->consume(mem_bytes);               \
    }

#define MEM_TRACKER_SAFE_RELEASE(mem_tracker, mem_bytes) \
    if (LIKELY((mem_tracker) != nullptr)) {              \
        (mem_tracker)->release(mem_bytes);               \
    }

} // namespace starrocks
