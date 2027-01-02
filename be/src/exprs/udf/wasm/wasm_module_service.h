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
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common/statusor.h"
#include "runtime/async_precondition.h"

// How the BE gets the compiled module of a WebAssembly UDF: compiled once per content in the background, and kept in
// memory and on disk for later queries.
namespace starrocks {

class WasmModule;

// The module of a .wasm file, as a fragment waits for it: compiled by a background pool, so that
// preparing the fragment blocks neither its RPC nor an execution thread. The fragment's drivers wait in
// PRECONDITION_BLOCK until it is ready (see AsyncPreconditions).
class WasmModuleHandle final : public AsyncPrecondition {
public:
    explicit WasmModuleHandle(std::string name) : _name(std::move(name)) {}

    bool is_ready() const override;
    bool add_ready_callback(std::function<void()> callback) override;
    std::string name() const override { return _name; }

    // The module, or why it could not be had. Only once ready.
    StatusOr<std::shared_ptr<WasmModule>> module() const;
    // Waits for it, for a caller that no driver waited for; fails after `timeout_ms`.
    StatusOr<std::shared_ptr<WasmModule>> wait(int64_t timeout_ms);
    // Where the module came from and how long that took, e.g. "compiled in 2830 ms".
    std::string origin() const;

    // Called once, by the pool.
    void set_result(StatusOr<std::shared_ptr<WasmModule>> result, std::string origin);

private:
    const std::string _name;
    mutable std::mutex _lock;
    std::condition_variable _ready_cv;
    std::atomic<bool> _ready{false};
    Status _status;
    std::shared_ptr<WasmModule> _module;
    std::string _origin;
    std::vector<std::function<void()>> _callbacks;
};

// The module of the .wasm file `path` (a downloaded function, whose path names the function and its
// version). Never waits for a compilation: a module compiled before, by this or another function with the
// same content, comes from memory or from the BE's disk cache of compiled modules; otherwise a background
// pool compiles it, at most wasm_udf_compile_thread_num modules at a time.
StatusOr<std::shared_ptr<WasmModuleHandle>> acquire_wasm_udf_module(const std::string& path);

} // namespace starrocks
