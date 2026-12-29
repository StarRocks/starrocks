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
#include <fstream>
#include <iterator>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "base/crypto/sha.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "common/config_path_fwd.h"
#include "common/config_udf_fwd.h"
#include "common/logging.h"
#include "common/thread/threadpool.h"
#include "exprs/udf/wasm/wasm_runtime.h"
#include "exprs/udf/wasm/wasm_udf.h"
#include "runtime/wasm_udf_metrics.h"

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

StatusOr<std::vector<uint8_t>> read_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return Status::InternalError(fmt::format("cannot open WebAssembly UDF module {}", path));
    }
    return std::vector<uint8_t>((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

// A module that failed to load is not retried by queries that come within this time.
constexpr int64_t kRetryFailedModuleAfterMs = 60 * 1000;

WasmUdfMetrics& metrics() {
    return WasmUdfMetrics::instance();
}

// Keeps the modules of the functions queries used lately in memory, and compiled modules on disk, so that a module is
// compiled once per content and engine, not once per query or per BE start.
//
// In memory, by the path of the downloaded .wasm file (which names the function and its version), so that acquire()
// needs no IO: a handle per path, ready or still loading. On disk, by the SHA-256 of the file's content and the engine
// (WasmModule::kCompiledTag), under user_function_dir. Loading reads only files this BE wrote, never a compiled module
// from a user: wasmtime trusts what it loads.
class WasmModuleService {
public:
    static WasmModuleService& instance() {
        // Never destroyed: its pool may still be loading a module when static destructors run.
        static auto* service = new WasmModuleService();
        return *service;
    }

    StatusOr<std::shared_ptr<WasmModuleHandle>> acquire(const std::string& path) {
        std::lock_guard guard(_lock);
        const int64_t now = MonotonicMillis();
        if (auto it = _entries.find(path); it != _entries.end()) {
            Entry& entry = it->second;
            if (entry.failed_at_ms == 0 || now - entry.failed_at_ms < kRetryFailedModuleAfterMs) {
                entry.last_used_ms = now;
                if (entry.handle->is_ready()) {
                    metrics().memory_hits.increment(1);
                }
                return entry.handle;
            }
            _entries.erase(it);
        }
        if (_pool == nullptr) {
            RETURN_IF_ERROR(ThreadPoolBuilder("wasm_udf_compile")
                                    .set_min_threads(0)
                                    .set_max_threads(std::max(1, config::wasm_udf_compile_thread_num))
                                    .build(&_pool));
            // Measure (and bound) what earlier runs of the BE left on disk.
            if (const std::string any = _disk_cache_path(""); !any.empty()) {
                RETURN_IF_ERROR(_pool->submit_func(
                        [dir = std::filesystem::path(any).parent_path()] { _trim_disk_cache(dir); }));
            }
        }
        auto handle = std::make_shared<WasmModuleHandle>(std::filesystem::path(path).filename().string());
        RETURN_IF_ERROR(_pool->submit_func([this, path, handle] { _load(path, handle); }));
        _entries.emplace(path, Entry{handle, now});
        metrics().loading.increment(1);
        return handle;
    }

private:
    struct Entry {
        std::shared_ptr<WasmModuleHandle> handle;
        int64_t last_used_ms = 0;
        // The loaded module, which entries of other paths with the same content share, and its size; once loaded.
        const WasmModule* module = nullptr;
        int64_t code_bytes = 0;
        // When it failed to load; 0 if it did not.
        int64_t failed_at_ms = 0;
    };

    void _load(const std::string& path, const std::shared_ptr<WasmModuleHandle>& handle) {
        const int64_t start = MonotonicMillis();
        std::string origin;
        auto result = _load_or_compile(path, handle, &origin);
        const int64_t elapsed = MonotonicMillis() - start;
        origin = result.ok() ? fmt::format("{} in {} ms", origin, elapsed)
                             : fmt::format("failed in {} ms: {}", elapsed, result.status().message());
        LOG(INFO) << "WebAssembly UDF module " << path << ": " << origin;
        {
            std::lock_guard guard(_lock);
            if (auto it = _entries.find(path); it != _entries.end() && it->second.handle == handle) {
                if (result.ok()) {
                    it->second.module = result->get();
                    it->second.code_bytes = (*result)->code_bytes();
                } else {
                    it->second.failed_at_ms = std::max<int64_t>(MonotonicMillis(), 1);
                }
            }
            _evict_locked();
        }
        metrics().loading.increment(-1);
        if (!result.ok()) {
            metrics().failures.increment(1);
        }
        // Wakes the fragments that wait for it, outside the lock.
        handle->set_result(std::move(result), std::move(origin));
    }

    StatusOr<std::shared_ptr<WasmModule>> _load_or_compile(const std::string& path,
                                                           const std::shared_ptr<WasmModuleHandle>& handle,
                                                           std::string* origin) {
        ASSIGN_OR_RETURN(auto bytes, read_file(path));
        SHA256Digest sha;
        sha.update(bytes.data(), bytes.size());
        sha.digest();
        const std::string digest = sha.hex();

        // The same content as another function, or another version of this one: still loaded, or being loaded by
        // another task, whose result this one takes. That task runs already, so waiting for it cannot starve.
        std::shared_ptr<WasmModuleHandle> loading;
        {
            std::lock_guard guard(_lock);
            if (auto it = _by_digest.find(digest); it != _by_digest.end()) {
                if (auto module = it->second.lock(); module != nullptr) {
                    *origin = "shared with another function";
                    metrics().memory_hits.increment(1);
                    return module;
                }
            }
            if (auto [it, inserted] = _loading_by_digest.emplace(digest, handle); !inserted) {
                loading = it->second;
            }
        }
        if (loading != nullptr) {
            auto module = loading->wait(std::numeric_limits<int32_t>::max());
            if (module.ok()) {
                *origin = "shared with another function";
                return module;
            }
            // It failed; this task tries on its own, without taking the content over.
        }
        DeferOp done([&] {
            std::lock_guard guard(_lock);
            if (auto it = _loading_by_digest.find(digest); it != _loading_by_digest.end() && it->second == handle) {
                _loading_by_digest.erase(it);
            }
        });

        const std::string cached = _disk_cache_path(digest);
        std::error_code ec;
        if (!cached.empty() && std::filesystem::exists(cached, ec)) {
            auto module = WasmModule::load(cached);
            if (module.ok() && check_wasm_udf_module(**module, path).ok()) {
                // Most recently used last, for _trim_disk_cache.
                std::filesystem::last_write_time(cached, std::filesystem::file_time_type::clock::now(), ec);
                *origin = "loaded from the disk cache";
                metrics().disk_hits.increment(1);
                return _remember(digest, std::move(module).value());
            }
            // Not this engine's, or damaged: compile it again, which replaces it.
            LOG(WARNING) << "cannot use compiled WebAssembly UDF module " << cached << ", compiling " << path
                         << " again: " << (module.ok() ? "it is not a UDF" : module.status().to_string());
            std::filesystem::remove(cached, ec);
        }

        const int64_t start = MonotonicMillis();
        ASSIGN_OR_RETURN(auto module, WasmModule::compile(bytes, path));
        metrics().compiled.increment(1);
        metrics().compile_ms.increment(MonotonicMillis() - start);
        RETURN_IF_ERROR(check_wasm_udf_module(*module, path));
        if (!cached.empty()) {
            // Failing to cache it only costs a compilation later.
            if (Status st = module->save(cached); st.ok()) {
                _trim_disk_cache(std::filesystem::path(cached).parent_path());
            } else {
                LOG(WARNING) << "cannot cache compiled WebAssembly UDF module " << path << ": " << st;
            }
        }
        *origin = fmt::format("compiled from {} bytes", bytes.size());
        return _remember(digest, std::move(module));
    }

    std::shared_ptr<WasmModule> _remember(const std::string& digest, std::shared_ptr<WasmModule> module) {
        std::lock_guard guard(_lock);
        _by_digest[digest] = module;
        return module;
    }

    // Drops the modules used least recently while those in memory take more than wasm_udf_module_cache_mb, and the
    // failures old enough to be retried. A dropped module lives on in the queries that use it.
    void _evict_locked() {
        const int64_t now = MonotonicMillis();
        for (auto it = _entries.begin(); it != _entries.end();) {
            bool retry = it->second.failed_at_ms != 0 && now - it->second.failed_at_ms >= kRetryFailedModuleAfterMs;
            it = retry ? _entries.erase(it) : std::next(it);
        }
        // Each module once, however many paths share it.
        auto loaded_bytes = [this] {
            std::unordered_set<const WasmModule*> counted;
            int64_t total = 0;
            for (const auto& [_, entry] : _entries) {
                if (entry.module != nullptr && counted.insert(entry.module).second) {
                    total += entry.code_bytes;
                }
            }
            return total;
        };
        const int64_t limit = std::max<int64_t>(config::wasm_udf_module_cache_mb, 0) << 20;
        int64_t total = loaded_bytes();
        while (total > limit) {
            auto victim = _entries.end();
            for (auto it = _entries.begin(); it != _entries.end(); ++it) {
                if (it->second.module != nullptr &&
                    (victim == _entries.end() || it->second.last_used_ms < victim->second.last_used_ms)) {
                    victim = it;
                }
            }
            if (victim == _entries.end()) {
                break;
            }
            _entries.erase(victim);
            total = loaded_bytes();
        }
        for (auto it = _by_digest.begin(); it != _by_digest.end();) {
            it = it->second.expired() ? _by_digest.erase(it) : std::next(it);
        }
        metrics().memory_bytes.set_value(total);
    }

    // Empty if the disk cache is off (wasm_udf_disk_cache_mb <= 0).
    static std::string _disk_cache_path(const std::string& digest) {
        if (config::wasm_udf_disk_cache_mb <= 0 || config::user_function_dir.empty()) {
            return {};
        }
        return fmt::format("{}/wasm_cache/{}.{}.cwasm", config::user_function_dir, digest, WasmModule::kCompiledTag);
    }

    // Removes the compiled modules used least recently while they take more than wasm_udf_disk_cache_mb.
    static void _trim_disk_cache(const std::filesystem::path& dir) {
        std::error_code ec;
        std::vector<std::pair<std::filesystem::file_time_type, std::filesystem::path>> files;
        int64_t total = 0;
        for (const auto& item : std::filesystem::directory_iterator(dir, ec)) {
            if (item.path().extension() != ".cwasm") {
                continue;
            }
            total += static_cast<int64_t>(item.file_size(ec));
            files.emplace_back(item.last_write_time(ec), item.path());
        }
        std::sort(files.begin(), files.end());
        const int64_t limit = std::max<int64_t>(config::wasm_udf_disk_cache_mb, 0) << 20;
        for (const auto& [_, file] : files) {
            if (total <= limit) {
                break;
            }
            total -= static_cast<int64_t>(std::filesystem::file_size(file, ec));
            std::filesystem::remove(file, ec);
        }
        metrics().disk_bytes.set_value(total);
    }

    std::mutex _lock;
    std::unordered_map<std::string, Entry> _entries;
    std::unordered_map<std::string, std::weak_ptr<WasmModule>> _by_digest;
    // The task loading each content, for the tasks of other paths with the same content.
    std::unordered_map<std::string, std::shared_ptr<WasmModuleHandle>> _loading_by_digest;
    std::unique_ptr<ThreadPool> _pool;
};

} // namespace

StatusOr<std::shared_ptr<WasmModuleHandle>> acquire_wasm_udf_module(const std::string& path) {
    return WasmModuleService::instance().acquire(path);
}

} // namespace starrocks
