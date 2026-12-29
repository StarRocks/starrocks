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

#include <memory>
#include <mutex>
#include <string>

#include "common/statusor.h"
#include "exprs/udf/udf_call_stub.h"

// WebAssembly scalar UDFs.
//
// A UDF is a core wasm module (wasm32, optionally importing WASI preview 1) that exchanges Arrow IPC
// streams with the BE through its linear memory. The module exports:
//
//   memory                          its linear memory
//   sr_alloc(len: i32) -> i32       returns a buffer of len bytes, or 0 if it cannot; the BE writes the
//                                   input there
//   sr_free(ptr: i32, len: i32)     releases a buffer returned by sr_alloc or by the UDF
//   <symbol>(ptr: i32, len: i32) -> i32
//                                   evaluates one batch: the input is an Arrow IPC stream holding one
//                                   record batch whose columns are the arguments; the result is the
//                                   address of three little-endian u32 [status, out_ptr, out_len].
//                                   status 0: out is an Arrow IPC stream with one record batch of one
//                                   column, the results, as many rows as the input.
//                                   status != 0: out is a UTF-8 error message.
//
// The BE frees the input and the output with sr_free once it has read the output.
//
// The module runs in-process in the sandbox of wasm_runtime.h: it can reach nothing but its own memory
// and the WASI calls the BE grants, which are none. Its module is compiled once in the background
// (wasm_module_service.h); each stub runs its own instance, so that drivers call it in parallel.
namespace starrocks {

class FunctionContext;
class RuntimeState;
class WasmModule;
class WasmModuleHandle;

// Whether this BE was built with WebAssembly UDF support (WITH_WASM_UDF).
bool wasm_udf_supported();

// The WebAssembly UDF of one expression: the module it waits for, and a stub per driver.
class WasmUdfFunction {
public:
    // Starts loading the module of the downloaded .wasm file `path`. The fragment's drivers wait for it in
    // PRECONDITION_BLOCK, so that neither the fragment's RPC nor an execution thread waits for a compilation.
    static StatusOr<std::shared_ptr<WasmUdfFunction>> open(RuntimeState* state, const std::string& path,
                                                           std::string symbol);

    WasmUdfFunction(std::shared_ptr<WasmModuleHandle> module, std::string symbol);

    // A stub calling the function in a new instance of its module. The module is loaded, unless the expression runs
    // where no driver waited for it (it was opened after its drivers were submitted): then this waits, until the
    // query is cancelled or times out. Notes where the module came from in the profile, once.
    std::unique_ptr<UDFCallStub> create_stub(FunctionContext* ctx, RuntimeState* state);

private:
    StatusOr<std::shared_ptr<WasmModule>> _wait(RuntimeState* state);

    const std::shared_ptr<WasmModuleHandle> _module;
    const std::string _symbol;
    std::once_flag _reported;
};

// Whether `module`, of the .wasm file `path`, exports the memory and the functions above but the UDF itself.
Status check_wasm_udf_module(const WasmModule& module, const std::string& path);

// Compiles the module in the .wasm file `path` and checks it, on the calling thread and without any cache. Queries
// use WasmUdfFunction instead.
StatusOr<std::shared_ptr<WasmModule>> compile_wasm_udf_module(const std::string& path);

// A stub running `symbol` in a new instance of `module`.
std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmModule> module,
                                                   const std::string& symbol);

} // namespace starrocks
