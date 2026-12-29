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

// What a BE built without WebAssembly UDF support (WITH_WASM_UDF=OFF) has of it: every use fails.

#include "exprs/udf/wasm/wasm_module_service.h"
#include "exprs/udf/wasm/wasm_udf.h"

namespace starrocks {

class WasmModule {};

namespace {

Status not_built() {
    return Status::NotSupported("this BE was built without WebAssembly UDF support (WITH_WASM_UDF=OFF)");
}

} // namespace

bool wasm_udf_supported() {
    return false;
}

StatusOr<std::shared_ptr<WasmUdfFunction>> WasmUdfFunction::open(RuntimeState* state, const std::string& path,
                                                                 std::string symbol) {
    return not_built();
}

std::unique_ptr<UDFCallStub> WasmUdfFunction::create_stub(FunctionContext* ctx, RuntimeState* state) {
    return create_error_call_stub(not_built());
}

Status check_wasm_udf_module(const WasmModule& module, const std::string& path) {
    return not_built();
}

StatusOr<std::shared_ptr<WasmModule>> compile_wasm_udf_module(const std::string& path) {
    return not_built();
}

std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmModule> module,
                                                   const std::string& symbol) {
    return create_error_call_stub(not_built());
}

StatusOr<std::shared_ptr<WasmModuleHandle>> acquire_wasm_udf_module(const std::string& path) {
    return not_built();
}

} // namespace starrocks
