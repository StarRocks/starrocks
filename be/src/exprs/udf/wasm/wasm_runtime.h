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

#include <wasmtime.h>

#include <atomic>
#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/statusor.h"

// The WebAssembly sandbox of the BE, on wasmtime: modules compiled once, and instances that run them in the BE
// process under the limits of their query. Built only WITH_WASM_UDF. What a UDF module exports and how it is called
// are not here but in wasm_udf.h.
namespace starrocks {

class MemTracker;

// A compiled module, linked against WASI preview 1 and shared by all its instances: compiling takes seconds for a
// module of a few MB, instantiating takes microseconds.
class WasmModule {
public:
    // Compiles the module in the file `path` on the calling thread. It is charged to the process, not to the query
    // that happens to compile it: its compiled code to the wasm_udf mem tracker, the rest to the process tracker.
    static StatusOr<std::shared_ptr<WasmModule>> compile(const std::string& path);
    // As compile(), from `bytes`, the content of the file `path`.
    static StatusOr<std::shared_ptr<WasmModule>> compile(const std::vector<uint8_t>& bytes, const std::string& path);

    // What a file written by save() is valid for: the wasmtime version and the engine settings. Bump the suffix when
    // those settings change.
    static constexpr std::string_view kCompiledTag = "wasmtime-" WASMTIME_VERSION "-sr1";
    // Loads the module that save() wrote to `file`, without compiling it; fails for a file of another engine
    // (kCompiledTag) or a damaged one. wasmtime trusts what it loads: only for files this BE wrote, never a user's.
    static StatusOr<std::shared_ptr<WasmModule>> load(const std::string& file);
    // Writes its compiled code to `file`, through a temporary file, so that a reader never sees a partial module.
    Status save(const std::string& file) const;

    ~WasmModule();
    WasmModule(const WasmModule&) = delete;
    WasmModule& operator=(const WasmModule&) = delete;

    // Whether it exports `name` as an extern of `kind`.
    bool exports(std::string_view name, wasm_externkind_t kind) const;
    // The size of its compiled code.
    int64_t code_bytes() const { return _code_bytes; }
    const wasmtime_instance_pre_t* instance_pre() const { return _pre; }

private:
    WasmModule(wasmtime_module_t* module, wasmtime_instance_pre_t* pre, int64_t code_bytes);
    // Links `module` against WASI; takes it over, also on failure.
    static StatusOr<std::shared_ptr<WasmModule>> _link(wasmtime_module_t* module, const std::string& path,
                                                       int64_t code_bytes);

    wasmtime_module_t* const _module;
    wasmtime_instance_pre_t* const _pre;
    const int64_t _code_bytes;
};

// The state of an instance's store, which the epoch callback, the WASI calls that wait and the linear memory read
// and write. Defined in wasm_runtime.cpp.
struct WasmStoreState;

// An instance of a module in a store of its own, for one caller at a time. What it may do is bounded:
// - its linear memory (one), by wasm_udf_max_memory_mb and by the limits of the tracker it is charged to: the query's,
//   so that growing it past them fails the call with MemoryLimitExceeded;
// - each call, by wasm_udf_call_timeout_ms from start_call() and by the query's cancellation;
// - WASI grants nothing: no files, environment or arguments, and stdio is discarded.
// A trap fails the call, not the process.
class WasmInstance {
public:
    // The memory WASI and the BE read and write; the only one an instance may have.
    static constexpr std::string_view kMemoryExport = "memory";

    struct Options {
        // Names the instance in errors, e.g. the UDF's symbol.
        std::string name;
        // Stops a running call once set; outlives the instance. Optional.
        const std::atomic<bool>* cancelled = nullptr;
        // Charged with the instance's linear memory; nullptr for the process-level wasm_udf tracker.
        std::shared_ptr<MemTracker> mem_tracker;
    };

    // Instantiates `module` and runs its WASI reactor initializer (_initialize), if it exports one.
    static StatusOr<std::unique_ptr<WasmInstance>> create(std::shared_ptr<WasmModule> module, Options options);

    // Deleting the store releases the charge of its linear memory.
    ~WasmInstance();
    WasmInstance(const WasmInstance&) = delete;
    WasmInstance& operator=(const WasmInstance&) = delete;

    // The exported function `name` taking `params` i32s and returning `results` i32s; nullopt if it exports no
    // function of that name, an error if it has another signature.
    StatusOr<std::optional<wasmtime_func_t>> find_func(std::string_view name, size_t params, size_t results);
    // As find_func(), but a missing function is an error.
    StatusOr<wasmtime_func_t> func(std::string_view name, size_t params, size_t results);

    // Starts the time a call, or a series of calls, may take: wasm_udf_call_timeout_ms from now.
    void start_call();

    // Calls `fn` with `args` (at most two i32s), storing its i32 result, if any, in `result`. Fails with Cancelled,
    // TimedOut or MemoryLimitExceeded when stopped for that, or with RuntimeError when the module traps.
    Status call(const wasmtime_func_t& fn, std::initializer_list<int32_t> args, int32_t* result = nullptr);

    // The `len` bytes at `ptr` of the linear memory, or an error naming them `what` if they are not all in it. Valid
    // until the module runs again: it may grow its memory, which may then move.
    StatusOr<uint8_t*> bytes(int32_t ptr, int64_t len, std::string_view what);

private:
    WasmInstance(std::shared_ptr<WasmModule> module, Options options);

    Status _init();
    // Why the module was stopped, if it was; `otherwise` if it was not.
    Status _stopped_or(Status otherwise) const;

    const std::shared_ptr<WasmModule> _module;
    const std::string _name;
    std::unique_ptr<WasmStoreState> _state;
    wasmtime_store_t* _store = nullptr;
    wasmtime_context_t* _cx = nullptr;
    wasmtime_instance_t _instance{};
    wasmtime_memory_t _memory{};
};

} // namespace starrocks
