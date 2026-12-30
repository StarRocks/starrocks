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
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include "common/logging.h"
#include "gutil/walltime.h"
#include "runtime/mem_tracker.h"

namespace starrocks::pipeline {

// Decides how many chunk sources one connector scan node runs at the same time: it estimates the memory a chunk source
// uses, divides the scan node's memory limit by it, and parks the chunk sources that did not get their memory.
class ConnectorScanOperatorIOTasksMemLimiter {
private:
    // Number of observations the mean of `chunk_source_mem_bytes` averages over. An unbounded
    // cumulative mean never forgets: after 10k chunk sources a 4GB outlier moves the estimate by
    // 0.04%, so a workload switch (a partition of wider row groups, a dictionary-encoded column of
    // long strings) leaves the limiter blind. Past this many observations the mean degrades into an
    // exponential moving average with the same weight.
    static constexpr int64_t kMemBytesMeanWindow = 16;
    // Per-observation decay of the high-water mark. Admission is decided by the tail, not the mean,
    // so the node stays cautious for a while after seeing an expensive chunk source instead of
    // forgetting it as soon as a cheap one follows.
    static constexpr int64_t kMemBytesHighWaterDecayNum = 15;
    static constexpr int64_t kMemBytesHighWaterDecayDen = 16;

    // What a chunk source uses, learned from the values reported so far.
    struct MemEstimate {
        int64_t count = 0;
        int64_t mean = 0;
        int64_t high_water = 0;

        void update(int64_t value) {
            // Weight the old mean by at most `window - 1` observations. Below the window this is the
            // exact running mean, unchanged from before; at and above it the update becomes
            // `mean += (value - mean) / window`.
            const int64_t weight = std::min(count, kMemBytesMeanWindow - 1);
            mean = (mean * weight + value) / (weight + 1);
            count = std::min(count + 1, kMemBytesMeanWindow);
            high_water = std::max(value, high_water * kMemBytesHighWaterDecayNum / kMemBytesHighWaterDecayDen);
        }
        // Admit on whichever is larger: the mean tracks the trend, the decaying high-water mark
        // keeps the tail from being averaged away.
        int64_t get() const { return std::max(mean, high_water); }
    };

    mutable std::mutex lock;

    const int64_t dop = 0;
    const bool shared_scan = false;
    // query scan mem limit means limit for all scan nodes.
    // scan mem limit means limit for this scan node.
    int64_t query_scan_mem_limit = std::numeric_limits<int64_t>::max();
    std::atomic<int64_t> scan_mem_limit = 0;
    std::atomic<int64_t> running_chunk_source_count = 0;
    int64_t data_source_mem_bytes = 0;
    // See update_chunk_source_mem_bytes. `chunk_source_mem_bytes` is the measured estimate, or the prior without one.
    MemEstimate prior_mem_estimate;
    MemEstimate measured_mem_estimate;
    std::atomic<int64_t> chunk_source_mem_bytes = 0;
    int64_t arb_chunk_source_mem_bytes = 0;
    mutable int64_t debug_output_timestamp = 0;
    std::atomic<int64_t> open_scan_operator_count = 0;
    // The part of a chunk source outside of its data source: the chunks it accumulates.
    int64_t chunk_mem_bytes = 0;

    // Chunk sources that were not admitted and wait until a running one gives its memory back.
    std::deque<std::function<void()>> waiters;
    size_t num_waiters_to_wake = 0;
    // Counts the events that wake waiters, for a chunk source to notice those it missed before it became a waiter.
    int64_t wakeup_epoch = 0;

    // Waiters one release wakes. Waking all of them would make every release a stampede of IO tasks that fail again.
    static constexpr size_t kWakeupsPerRelease = 2;

public:
    ConnectorScanOperatorIOTasksMemLimiter(int64_t dop, bool shared_scan) : dop(dop), shared_scan(shared_scan) {}

    int available_chunk_source_count(int32_t plan_node_id, int driver_sequence) const {
        int64_t scan_mem_limit_value = scan_mem_limit.load(std::memory_order_relaxed);
        int64_t running_chunk_source_count_value = running_chunk_source_count.load(std::memory_order_relaxed);
        int64_t chunk_source_mem_bytes_value = get_chunk_source_mem_bytes();

        int64_t max_count = std::max<int64_t>(1, scan_mem_limit_value / chunk_source_mem_bytes_value);
        int64_t avail_count = max_count;
        int64_t per_count = avail_count / dop;
        // Hand the remainder to the first few drivers instead of granting every driver an extra
        // slot. The non-shared path used to add 1 unconditionally, so the dop drivers summed to
        // `max_count + dop` concurrent chunk sources and over-committed this node's budget by
        // `dop * chunk_source_mem_bytes`, on top of whatever the estimate already got wrong.
        if (driver_sequence < (avail_count - per_count * dop)) {
            per_count += 1;
        }
        if (!shared_scan) {
            // Without shared scan each driver drains its own morsel queue, so a zero quota would
            // park those morsels for the whole query. Keep that escape, but bound it at one chunk
            // source for the drivers that would otherwise get none, rather than one extra for all.
            per_count = std::max<int64_t>(1, per_count);
        }

        [[maybe_unused]] auto build_debug_string = [&]() {
            std::stringstream ss;
            ss << "available_chunk_source_count. max_count=" << max_count << "(" << scan_mem_limit_value << "/"
               << chunk_source_mem_bytes_value << "), query_scan_mem_limit = " << query_scan_mem_limit
               << ", running_chunk_source_count = " << running_chunk_source_count_value << ", dop = " << dop
               << ", avail_count = " << avail_count << ", op_id = " << plan_node_id << "/" << driver_sequence
               << ", per_count = " << per_count;
            return ss.str();
        };

        if (VLOG_OPERATOR_IS_ON) {
            int64_t now = GetCurrentTimeMicros();
            // output every 1 second.
            if (now - debug_output_timestamp > 1000000) {
                VLOG_OPERATOR << build_debug_string();
                debug_output_timestamp = now;
            }
        }
        return per_count;
    }

    int64_t get_running_chunk_source_count() const {
        return running_chunk_source_count.load(std::memory_order_relaxed);
    }

    // Counts a chunk source that holds its memory as running.
    void add_running_chunk_source() {
        std::lock_guard<std::mutex> L(lock);
        running_chunk_source_count += 1;
    }

    // Counts a chunk source that did not get its memory as running if no other one runs. The scan node has to make
    // progress whatever the memory limits are.
    bool add_running_chunk_source_if_none() {
        std::lock_guard<std::mutex> L(lock);
        if (running_chunk_source_count != 0) return false;
        running_chunk_source_count += 1;
        return true;
    }

    // The caller gave the memory of a running chunk source back. It may hold operator locks, so the waiters are only
    // marked here: somebody has to call wake_waiters() after the locks are released.
    void remove_running_chunk_source() {
        std::lock_guard<std::mutex> L(lock);
        running_chunk_source_count -= 1;
        ++wakeup_epoch;
        // A woken waiter may never run again (its operator is finished), so it can not be relied on to wake the others.
        // As long as another chunk source runs its release wakes more of them, but the last one has to wake them all.
        num_waiters_to_wake =
                running_chunk_source_count == 0 ? waiters.size() : num_waiters_to_wake + kWakeupsPerRelease;
        num_waiters_to_wake = std::min(num_waiters_to_wake, waiters.size());
    }

    // An admission succeeded, so another one may as well.
    void mark_one_waiter() {
        std::lock_guard<std::mutex> L(lock);
        ++wakeup_epoch;
        num_waiters_to_wake = std::min(num_waiters_to_wake + 1, waiters.size());
    }

    // To be read before trying to reserve memory, see add_waiter.
    int64_t get_wakeup_epoch() const {
        std::lock_guard<std::mutex> L(lock);
        return wakeup_epoch;
    }

    // Returns false if the caller has to try again instead of waiting: no chunk source runs, so that nobody would call
    // `wake`, or memory may have been given back since `epoch`, which woke only those that were waiting by then.
    bool add_waiter(std::function<void()> wake, int64_t epoch) {
        std::lock_guard<std::mutex> L(lock);
        if (running_chunk_source_count == 0 || epoch != wakeup_epoch) return false;
        waiters.emplace_back(std::move(wake));
        return true;
    }

    // Must be called without holding any lock, since waking an operator evaluates its state.
    void wake_waiters() {
        std::vector<std::function<void()>> to_wake;
        {
            std::lock_guard<std::mutex> L(lock);
            for (; num_waiters_to_wake > 0 && !waiters.empty(); --num_waiters_to_wake) {
                to_wake.emplace_back(std::move(waiters.front()));
                waiters.pop_front();
            }
            num_waiters_to_wake = 0;
        }
        for (auto& wake : to_wake) {
            wake();
        }
    }

    // `measured` tells a value reported by a reader that opened the data it reads, which knows the columns it needs,
    // from a prior: the initial guess, and the guess of a file that was split into tasks, which counts whole row
    // groups and overestimates a narrow scan of a wide table by an order of magnitude. Priors are only good until the
    // first measured value arrives. After that they are kept apart, as files are split during the whole query and
    // would keep pushing the high-water mark up. A chunk source whose reader measures nothing still uses them: one scan
    // node may mix native and JNI readers, and what the former measure says nothing about the latter.
    void update_chunk_source_mem_bytes(int64_t value, bool measured) {
        if (value <= 0) return;
        value = std::min(value, query_scan_mem_limit);

        std::lock_guard<std::mutex> L(lock);
        (measured ? measured_mem_estimate : prior_mem_estimate).update(value);
        const MemEstimate& estimate = measured_mem_estimate.count > 0 ? measured_mem_estimate : prior_mem_estimate;
        chunk_source_mem_bytes.store(estimate.get(), std::memory_order_relaxed);
    }

    void set_query_scan_mem_limit(int64_t value) { query_scan_mem_limit = value; }
    void update_scan_mem_limit(int64_t value) { scan_mem_limit.store(value, std::memory_order_relaxed); }
    void update_arb_chunk_source_mem_bytes(int64_t value) {
        value = std::min(value, query_scan_mem_limit);
        arb_chunk_source_mem_bytes = value;
    }
    int64_t get_arb_chunk_source_mem_bytes() const { return arb_chunk_source_mem_bytes; }

    void set_data_source_mem_bytes(int64_t value) { data_source_mem_bytes = value; }
    int64_t get_data_source_mem_bytes() const { return data_source_mem_bytes; }

    void update_chunk_mem_bytes(int64_t value) {
        std::lock_guard<std::mutex> L(lock);
        chunk_mem_bytes = std::max(value, chunk_mem_bytes * kMemBytesHighWaterDecayNum / kMemBytesHighWaterDecayDen);
    }
    int64_t get_chunk_mem_bytes() const {
        std::lock_guard<std::mutex> L(lock);
        return chunk_mem_bytes;
    }
    int64_t get_chunk_source_mem_bytes() const { return chunk_source_mem_bytes.load(std::memory_order_relaxed); }
    int64_t get_prior_chunk_source_mem_bytes() const {
        std::lock_guard<std::mutex> L(lock);
        return prior_mem_estimate.get();
    }

    int64_t update_open_scan_operator_count(int delta) {
        return open_scan_operator_count.fetch_add(delta, std::memory_order_seq_cst);
    }
};

// Reserves `bytes` for a chunk source in `scan_tracker`, the book of what the running chunk sources are expected to use.
// Returns false, and reserves nothing, if one of these does not hold:
// 1. The book: the reservations of the query fit its scan limit, and those of all queries fit `scan_ratio` of the
//    query pool or resource group. The latter is what keeps N queries from using N times the scan share.
// 2. The memory that is really used, which `query_tracker` and its parents record, leaves room for `bytes`.
//    The process tracker is left out: it includes the page cache and data cache, which shrink on demand.
// A `scan_ratio` of 0 turns the checks off. The bytes are still booked, for the other queries to see.
inline bool try_reserve_scan_mem(MemTracker* scan_tracker, const MemTracker* query_tracker, double scan_ratio,
                                 int64_t bytes) {
    if (scan_ratio <= 0) {
        scan_tracker->consume(bytes);
        return true;
    }
    for (const MemTracker* t = query_tracker; t != nullptr && t->type() != MemTrackerType::PROCESS; t = t->parent()) {
        if (t->has_limit() && t->consumption() + bytes > t->limit()) {
            return false;
        }
    }
    if (scan_tracker->try_consume(bytes) != nullptr) {
        return false;
    }
    // Checked after the reservation, so that concurrent callers see each other and cannot pass the cap together. They
    // may all back off instead, and then retry as any other chunk source that did not get its memory.
    for (const MemTracker* t = scan_tracker->parent(); t != nullptr; t = t->parent()) {
        if (t->has_limit() && t->consumption() > static_cast<int64_t>(t->limit() * scan_ratio)) {
            scan_tracker->release(bytes);
            return false;
        }
    }
    return true;
}

} // namespace starrocks::pipeline
