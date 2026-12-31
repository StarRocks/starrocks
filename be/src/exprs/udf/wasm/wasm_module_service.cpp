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

#include "exprs/udf/wasm/wasm_module_service.h"

#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <unordered_map>

#include "base/time/time.h"
#include "common/config_udf_fwd.h"
#include "common/logging.h"
#include "common/thread/threadpool.h"
#include "exprs/udf/wasm/wasm_runtime.h"
#include "exprs/udf/wasm/wasm_udf.h"

namespace starrocks {

bool WasmModuleHandle::is_ready() const {
    return _ready.load(std::memory_order_acquire);
}

bool WasmModuleHandle::add_ready_callback(std::function<void()> callback) {
    std::lock_guard guard(_lock);
    if (_ready.load(std::memory_order_relaxed)) {
        return false;
    }
    _callbacks.emplace_back(std::move(callback));
    return true;
}

void WasmModuleHandle::set_result(StatusOr<std::shared_ptr<WasmModule>> result, std::string origin) {
    std::vector<std::function<void()>> callbacks;
    {
        std::lock_guard guard(_lock);
        DCHECK(!_ready.load(std::memory_order_relaxed));
        if (result.ok()) {
            _module = std::move(result).value();
        } else {
            _status = result.status();
        }
        _origin = std::move(origin);
        _ready.store(true, std::memory_order_release);
        callbacks.swap(_callbacks);
    }
    _ready_cv.notify_all();
    for (auto& callback : callbacks) {
        callback();
    }
}

StatusOr<std::shared_ptr<WasmModule>> WasmModuleHandle::module() const {
    std::lock_guard guard(_lock);
    if (!_ready.load(std::memory_order_relaxed)) {
        return Status::InternalError(fmt::format("WebAssembly UDF module {} is not loaded yet", _name));
    }
    if (!_status.ok()) {
        return _status;
    }
    return _module;
}

StatusOr<std::shared_ptr<WasmModule>> WasmModuleHandle::wait(int64_t timeout_ms) {
    {
        std::unique_lock lock(_lock);
        if (!_ready_cv.wait_for(lock, std::chrono::milliseconds(std::max<int64_t>(timeout_ms, 0)),
                                [this] { return _ready.load(std::memory_order_relaxed); })) {
            return Status::TimedOut(
                    fmt::format("WebAssembly UDF module {} is still loading after {} ms", _name, timeout_ms));
        }
    }
    return module();
}

std::string WasmModuleHandle::origin() const {
    std::lock_guard guard(_lock);
    return _origin;
}

namespace {

// Keeps the modules of the functions queries used lately in memory, so that a module is compiled once, not once
// per query. By the path of the downloaded .wasm file, which names the function and its version, so that acquire()
// needs no IO: a handle per path, ready or still loading.
class WasmModuleService {
public:
    static WasmModuleService& instance() {
        // Never destroyed: its pool may still be loading a module when static destructors run.
        static auto* service = new WasmModuleService();
        return *service;
    }

    StatusOr<std::shared_ptr<WasmModuleHandle>> acquire(const std::string& path) {
        std::lock_guard guard(_lock);
        if (auto it = _entries.find(path); it != _entries.end()) {
            it->second.last_used_ms = MonotonicMillis();
            return it->second.handle;
        }
        if (_pool == nullptr) {
            RETURN_IF_ERROR(ThreadPoolBuilder("wasm_udf_compile")
                                    .set_min_threads(0)
                                    .set_max_threads(std::max(1, config::wasm_udf_compile_thread_num))
                                    .build(&_pool));
        }
        auto handle = std::make_shared<WasmModuleHandle>(std::filesystem::path(path).filename().string());
        RETURN_IF_ERROR(_pool->submit_func([this, path, handle] { _load(path, handle); }));
        _entries.emplace(path, Entry{handle, MonotonicMillis()});
        return handle;
    }

private:
    struct Entry {
        std::shared_ptr<WasmModuleHandle> handle;
        int64_t last_used_ms = 0;
        // The size of the loaded module's compiled code; 0 until it is loaded.
        int64_t code_bytes = 0;
    };

    void _load(const std::string& path, const std::shared_ptr<WasmModuleHandle>& handle) {
        const int64_t start = MonotonicMillis();
        auto result = compile_wasm_udf_module(path);
        const int64_t elapsed = MonotonicMillis() - start;
        std::string origin = result.ok() ? fmt::format("compiled in {} ms", elapsed)
                                         : fmt::format("failed in {} ms: {}", elapsed, result.status().message());
        LOG(INFO) << "WebAssembly UDF module " << path << ": " << origin;
        {
            std::lock_guard guard(_lock);
            if (auto it = _entries.find(path); it != _entries.end() && it->second.handle == handle) {
                if (result.ok()) {
                    it->second.code_bytes = (*result)->code_bytes();
                } else {
                    // The queries waiting for it fail with the reason; the next query loads it again.
                    _entries.erase(it);
                }
            }
            _evict_locked();
        }
        // Wakes the fragments that wait for it, outside the lock.
        handle->set_result(std::move(result), std::move(origin));
    }

    // Drops the modules used least recently while those in memory take more than wasm_udf_module_cache_mb. A
    // dropped module lives on in the queries that use it.
    void _evict_locked() {
        int64_t total = 0;
        for (const auto& [_, entry] : _entries) {
            total += entry.code_bytes;
        }
        const int64_t limit = std::max<int64_t>(config::wasm_udf_module_cache_mb, 0) << 20;
        while (total > limit) {
            auto victim = _entries.end();
            for (auto it = _entries.begin(); it != _entries.end(); ++it) {
                if (it->second.code_bytes > 0 &&
                    (victim == _entries.end() || it->second.last_used_ms < victim->second.last_used_ms)) {
                    victim = it;
                }
            }
            if (victim == _entries.end()) {
                break;
            }
            total -= victim->second.code_bytes;
            _entries.erase(victim);
        }
    }

    std::mutex _lock;
    std::unordered_map<std::string, Entry> _entries;
    std::unique_ptr<ThreadPool> _pool;
};

} // namespace

StatusOr<std::shared_ptr<WasmModuleHandle>> acquire_wasm_udf_module(const std::string& path) {
    return WasmModuleService::instance().acquire(path);
}

} // namespace starrocks
