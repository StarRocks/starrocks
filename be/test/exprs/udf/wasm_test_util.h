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

#include <gtest/gtest.h>
#include <wasmtime.h>

#include <string>

namespace starrocks {

// Assembles the WebAssembly text of a test module.
inline std::string wat_to_wasm(const std::string& wat) {
    wasm_byte_vec_t bytes;
    wasmtime_error_t* err = wasmtime_wat2wasm(wat.data(), wat.size(), &bytes);
    if (err != nullptr) {
        wasm_byte_vec_t msg;
        wasmtime_error_message(err, &msg);
        std::string m(msg.data, msg.size);
        wasm_byte_vec_delete(&msg);
        wasmtime_error_delete(err);
        ADD_FAILURE() << "bad test module: " << m;
        return {};
    }
    std::string out(bytes.data, bytes.size);
    wasm_byte_vec_delete(&bytes);
    return out;
}

} // namespace starrocks
