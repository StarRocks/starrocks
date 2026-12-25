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

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <array>
#include <atomic>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <utility>
#include <vector>

#include "base/compression/compression_context_pool_metrics.h"
#include "base/status.h"
#include "base/statusor.h"

namespace starrocks::compression {

/**
 * A compression context pool preserves many unused compression context.
 *
 * The caller can apply a compression context from the pool through `get()` and then use it.
 * When the compression context is finished being used, it will automatically call the delete
 * function of unique_ptr `ReturnToPoolDeleter` and then return the context to the pool.
 *
 * Under normal circumstances, compression context will not be cleaned up, if you want to free
 * all the context in the pool, you can call `flush_deep()`.
 */
template <typename T, typename Creator, typename Deleter, typename Resetter>
class CompressionContextPool {
private:
    using InternalRef = std::unique_ptr<T, Deleter>;

    class ReturnToPoolDeleter {
    public:
        using Pool = CompressionContextPool<T, Creator, Deleter, Resetter>;

        explicit ReturnToPoolDeleter(Pool* pool) : _pool(pool) {}

        void operator()(T* t) {
            if (_pool == nullptr) {
                return;
            }
            InternalRef ptr(t, _pool->_deleter);
            _pool->add(std::move(ptr));
        }

    private:
        Pool* _pool;
    };

public:
    using Object = T;
    using Ref = std::unique_ptr<T, ReturnToPoolDeleter>;

    explicit CompressionContextPool(const std::string& pool_name, Creator creator = Creator(),
                                    Deleter deleter = Deleter(), Resetter resetter = Resetter())
            : _creator(std::move(creator)),
              _deleter(std::move(deleter)),
              _resetter(std::move(resetter)),
              _created_counter(0) {
        register_compression_context_pool_metric(pool_name, &_created_counter);
    }

    StatusOr<Ref> get() {
        InternalRef ctx;
        const size_t start = shard_index();
        {
            std::lock_guard<std::mutex> lock(_shards[start].mu);
            auto& contexts = _shards[start].contexts;
            if (!contexts.empty()) {
                ctx = std::move(contexts.back());
                contexts.pop_back();
            }
        }
        if (ctx == nullptr) {
            for (size_t offset = 1; offset < kNumShards; ++offset) {
                auto& shard = _shards[(start + offset) % kNumShards];
                std::unique_lock<std::mutex> lock(shard.mu, std::try_to_lock);
                if (lock.owns_lock() && !shard.contexts.empty()) {
                    ctx = std::move(shard.contexts.back());
                    shard.contexts.pop_back();
                    break;
                }
            }
        }
        if (ctx == nullptr) {
            ASSIGN_OR_RETURN(T * t, _creator());
            _created_counter.fetch_add(1, std::memory_order_relaxed);
            return Ref(t, get_deleter());
        }
        DCHECK(ctx != nullptr);
        return Ref(ctx.release(), get_deleter());
    }

    size_t created_count() const { return _created_counter.load(); }

    ReturnToPoolDeleter get_deleter() { return ReturnToPoolDeleter(this); }

    static Ref get_default() { return Ref(nullptr, get_default_deleter()); }

    static ReturnToPoolDeleter get_default_deleter() { return ReturnToPoolDeleter(nullptr); }

    Resetter& get_resetter() { return _resetter; }

private:
    static constexpr size_t kNumShards = 16;

    struct alignas(64) Shard {
        std::mutex mu;
        std::vector<InternalRef> contexts;
    };

    static size_t shard_index() {
        static std::atomic<size_t> next_idx{0};
        // Plain trivially-destructible integer avoids any thread-exit destructor race
        // with static/global pool destruction (see #83981).
        thread_local size_t idx = next_idx.fetch_add(1, std::memory_order_relaxed) % kNumShards;
        return idx;
    }

    void add(InternalRef ptr) {
        DCHECK(ptr);
        Status status = _resetter(ptr.get());
        // if reset fail, then delete this context
        if (!status.ok()) {
            return;
        }

        const size_t idx = shard_index();
        std::lock_guard<std::mutex> lock(_shards[idx].mu);
        try {
            _shards[idx].contexts.emplace_back(std::move(ptr));
        } catch (const std::bad_alloc&) {
            // Never let allocation failure escape ReturnToPoolDeleter (noexcept);
            // emplace_back gives the strong guarantee so ptr is destroyed on exit.
        }
    }

    Creator _creator;
    Deleter _deleter;
    Resetter _resetter;

    std::array<Shard, kNumShards> _shards;

    std::atomic<size_t> _created_counter;
};
} // namespace starrocks::compression
