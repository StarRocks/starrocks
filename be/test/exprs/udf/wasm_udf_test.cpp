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

#include "exprs/udf/wasm/wasm_udf.h"

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "common/config_path_fwd.h"
#include "common/config_udf_fwd.h"
#include "exprs/function_context.h"
#include "exprs/udf/udf_strict.h"
#include "exprs/udf/wasm/wasm_module_service.h"
#include "types/type_descriptor.h"

#ifdef STARROCKS_WITH_WASM_UDF
#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>
#include <fmt/format.h>

#include <chrono>

#include "exprs/udf/wasm_test_util.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#endif

namespace starrocks {

#ifdef STARROCKS_WITH_WASM_UDF

namespace {

// The parts of the ABI every test module shares: a memory, a bump allocator that frees everything at
// once (the BE frees each call's buffers before the next call), and a no-op host-visible state.
constexpr const char* kPrelude = R"(
  (memory (export "memory") 1)
  (global $bump (mut i32) (i32.const 1024))
  (func (export "sr_alloc") (param $len i32) (result i32)
    (local $p i32)
    (local.set $p (global.get $bump))
    (global.set $bump (i32.add (local.get $p) (local.get $len)))
    (block $fits
      (br_if $fits (i32.le_u (global.get $bump) (i32.mul (memory.size) (i32.const 65536))))
      (br_if $fits (i32.ne (memory.grow (i32.add (i32.shr_u (local.get $len) (i32.const 16)) (i32.const 1)))
                           (i32.const -1)))
      unreachable)
    (local.get $p))
  (func (export "sr_free") (param i32 i32) (global.set $bump (i32.const 1024)))
  ;; Writes the result descriptor [status, ptr, len] at address 0 and returns its address.
  (func $result (param $status i32) (param $ptr i32) (param $len i32) (result i32)
    (i32.store (i32.const 0) (local.get $status))
    (i32.store (i32.const 4) (local.get $ptr))
    (i32.store (i32.const 8) (local.get $len))
    (i32.const 0))
  (data (i32.const 16) "the input was rejected")
)";

// Each function is one test's UDF; the module exports all of them.
constexpr const char* kFunctions = R"(
  ;; Returns its input: a batch of one column is also a valid result for a UDF of that column's type.
  (func (export "echo") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 0) (local.get $p) (local.get $l)))
  (func (export "fail") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 1) (i32.const 16) (i32.const 22)))
  (func (export "trap") (param $p i32) (param $l i32) (result i32)
    unreachable)
  (func (export "spin") (param $p i32) (param $l i32) (result i32)
    (loop $forever (br $forever))
    (i32.const 0))
  ;; Grows the memory by 32 MiB, then echoes. memory.grow returns -1 when the store limit refuses it.
  (func (export "grow") (param $p i32) (param $l i32) (result i32)
    (if (i32.eq (memory.grow (i32.const 512)) (i32.const -1)) (then unreachable))
    (call $result (i32.const 0) (local.get $p) (local.get $l)))
  (func (export "out_of_bounds") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 0) (i32.const 0x7ffffff0) (i32.const 64)))
  (func (export "garbage") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 0) (i32.const 16) (i32.const 22)))
  (func (export "bad_signature") (param $p i32) (result i32)
    (i32.const 0))
)";

class WasmUdfTest : public ::testing::Test {
protected:
    void SetUp() override {
        _dir = std::filesystem::temp_directory_path() /
               ("wasm_udf_test_" + std::to_string(::getpid()) + "_" +
                ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(_dir);
        _saved_max_memory_mb = config::wasm_udf_max_memory_mb;
        _saved_timeout_ms = config::wasm_udf_call_timeout_ms;
        _ctx.reset(FunctionContext::create_test_context({TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor(TYPE_BIGINT)));
    }

    void TearDown() override {
        config::wasm_udf_max_memory_mb = _saved_max_memory_mb;
        config::wasm_udf_call_timeout_ms = _saved_timeout_ms;
        std::filesystem::remove_all(_dir);
    }

    std::string write_module(const std::string& wat, const std::string& name = "udf.wasm") {
        auto path = (_dir / name).string();
        std::ofstream(path, std::ios::binary) << wat_to_wasm(wat);
        return path;
    }

    std::shared_ptr<WasmModule> compile(const std::string& wat) {
        auto module = compile_wasm_udf_module(write_module(wat));
        EXPECT_TRUE(module.ok()) << module.status();
        return module.ok() ? module.value() : nullptr;
    }

    std::shared_ptr<WasmModule> udf_module() { return compile(std::string("(module") + kPrelude + kFunctions + ")"); }

    static Columns bigint_input(size_t num_rows) {
        auto column = Int64Column::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < num_rows; ++i) {
            column->append(static_cast<int64_t>(i) * 3);
            nulls->append(i % 7 == 0);
        }
        return {NullableColumn::create(std::move(column), std::move(nulls))};
    }

    std::filesystem::path _dir;
    std::unique_ptr<FunctionContext> _ctx;
    int64_t _saved_max_memory_mb = 0;
    int64_t _saved_timeout_ms = 0;
};

TEST_F(WasmUdfTest, supported) {
    ASSERT_TRUE(wasm_udf_supported());
}

TEST_F(WasmUdfTest, echo_round_trips_values_and_nulls) {
    auto module = udf_module();
    ASSERT_NE(module, nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
    // Two batches: the stub's instance is reused, and its allocator state carries over.
    for (size_t rows : {4096, 3}) {
        auto input = bigint_input(rows);
        ASSIGN_OR_ASSERT_FAIL(auto result, stub->evaluate(input, rows));
        ASSERT_EQ(rows, result->size());
        for (size_t i = 0; i < rows; ++i) {
            ASSERT_EQ(input[0]->get(i).is_null(), result->get(i).is_null()) << i;
            if (!result->is_null(i)) {
                ASSERT_EQ(static_cast<int64_t>(i) * 3, result->get(i).get_int64()) << i;
            }
        }
    }
}

// A strict function is called with the rows that have no NULL argument only, and its arguments are not nullable.
TEST_F(WasmUdfTest, strict_calls_the_module_without_null_rows) {
    auto module = udf_module();
    ASSERT_NE(module, nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
    const size_t rows = 20;
    auto input = bigint_input(rows);
    ASSIGN_OR_ASSERT_FAIL(auto selection, UdfNullPolicy(true).select_rows(input, rows));
    size_t called_rows = 0;
    ASSIGN_OR_ASSERT_FAIL(auto result, call_scalar_udf(selection, TypeDescriptor(TYPE_BIGINT), input,
                                                       [&](const Columns& args, size_t num_rows) {
                                                           EXPECT_FALSE(args[0]->is_nullable());
                                                           called_rows = num_rows;
                                                           return stub->evaluate(args, num_rows);
                                                       }));
    ASSERT_EQ(rows - 3, called_rows); // rows 0, 7 and 14 are NULL
    ASSERT_EQ(rows, result->size());
    for (size_t i = 0; i < rows; ++i) {
        ASSERT_EQ(i % 7 == 0, result->is_null(i)) << i;
        if (!result->is_null(i)) {
            ASSERT_EQ(static_cast<int64_t>(i) * 3, result->get(i).get_int64()) << i;
        }
    }
}

TEST_F(WasmUdfTest, instances_run_concurrently) {
    auto module = udf_module();
    ASSERT_NE(module, nullptr);
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
            auto input = bigint_input(1024);
            for (int i = 0; i < 50; ++i) {
                auto result = stub->evaluate(input, 1024);
                if (!result.ok() || result.value()->size() != 1024) {
                    ++failures;
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    ASSERT_EQ(0, failures.load());
}

TEST_F(WasmUdfTest, error_status_fails_with_the_udf_message) {
    auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "fail");
    auto result = stub->evaluate(bigint_input(10), 10);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().message().find("the input was rejected") != std::string::npos) << result.status();
}

TEST_F(WasmUdfTest, trap_fails_the_call_not_the_process) {
    auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "trap");
    auto result = stub->evaluate(bigint_input(10), 10);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().message().find("trapped") != std::string::npos) << result.status();
    // The cause comes first, not the backtrace.
    ASSERT_TRUE(result.status().message().find("trapped: wasm `unreachable` instruction executed") != std::string::npos)
            << result.status();
}

TEST_F(WasmUdfTest, cancelling_the_query_stops_a_running_call) {
    config::wasm_udf_call_timeout_ms = 0; // no timeout: only the cancel can stop the call
    RuntimeState state;
    _ctx->set_runtime_state(&state);
    auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "spin");
    std::thread canceller([&state] {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        state.set_is_cancelled(true);
    });
    auto start = std::chrono::steady_clock::now();
    auto result = stub->evaluate(bigint_input(10), 10);
    auto elapsed = std::chrono::steady_clock::now() - start;
    canceller.join();
    ASSERT_TRUE(result.status().is_cancelled()) << result.status();
    ASSERT_LT(elapsed, std::chrono::seconds(10));

    // A stub made while the query is cancelled stops in its first call.
    auto late = create_wasm_call_stub(_ctx.get(), udf_module(), "spin");
    ASSERT_TRUE(late->evaluate(bigint_input(10), 10).status().is_cancelled());
    _ctx->set_runtime_state(nullptr);
}

TEST_F(WasmUdfTest, linear_memory_is_charged_to_the_fragment_instance) {
    RuntimeState state;
    state.init_instance_mem_tracker();
    _ctx->set_runtime_state(&state);
    // Compiled first: its code is charged to the process-wide tracker.
    auto module = udf_module();
    MemTracker* process_wide = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker();
    int64_t process_wide_before = process_wide->consumption();
    std::shared_ptr<MemTracker> instance = state.instance_mem_tracker_ptr();

    config::wasm_udf_max_memory_mb = 64;
    auto stub = create_wasm_call_stub(_ctx.get(), module, "grow");
    ASSERT_OK(stub->evaluate(bigint_input(10), 10).status());
    ASSERT_GE(instance->consumption(), 32LL << 20);
    ASSERT_EQ(process_wide_before, process_wide->consumption());

    // The stub keeps the tracker, and releases its charge when destroyed, even after the fragment.
    _ctx->set_runtime_state(nullptr);
    stub.reset();
    ASSERT_EQ(0, instance->consumption());
}

TEST_F(WasmUdfTest, bad_results_are_errors) {
    auto module = udf_module();
    for (const char* symbol : {"out_of_bounds", "garbage"}) {
        auto stub = create_wasm_call_stub(_ctx.get(), module, symbol);
        auto result = stub->evaluate(bigint_input(10), 10);
        ASSERT_FALSE(result.ok()) << symbol;
    }
}

// A module whose function "result" returns one string column with these offsets and values.
std::string string_result_module(const std::vector<int32_t>& offsets, const std::string& values) {
    const auto rows = static_cast<int64_t>(offsets.size() - 1);
    auto data = arrow::ArrayData::Make(
            arrow::utf8(), rows, {nullptr, arrow::Buffer::FromVector(offsets), arrow::Buffer::FromString(values)}, 0);
    auto batch =
            arrow::RecordBatch::Make(arrow::schema({arrow::field("r", arrow::utf8())}), rows, {arrow::MakeArray(data)});
    auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto writer = arrow::ipc::MakeStreamWriter(sink, batch->schema()).ValueOrDie();
    EXPECT_TRUE(writer->WriteRecordBatch(*batch).ok());
    EXPECT_TRUE(writer->Close().ok());
    auto stream = sink->Finish().ValueOrDie();
    std::string escaped;
    for (int64_t i = 0; i < stream->size(); ++i) {
        escaped += fmt::format("\\{:02x}", stream->data()[i]);
    }
    return std::string("(module") + kPrelude + R"(
      (data (i32.const 32768) ")" +
           escaped + R"(")
      (func (export "result") (param $p i32) (param $l i32) (result i32)
        (call $result (i32.const 0) (i32.const 32768) (i32.const )" +
           std::to_string(stream->size()) + R"()))
    ))";
}

// A stream that decodes but whose string offsets point outside its values is refused before its rows are read.
TEST_F(WasmUdfTest, invalid_arrow_data_is_an_error) {
    std::vector<int32_t> offsets(11, 3);
    offsets[0] = 0;
    offsets[1] = 1 << 20;
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context(
            {TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor::create_varchar_type(100)));
    auto stub = create_wasm_call_stub(ctx.get(), compile(string_result_module(offsets, "abc")), "result");
    auto result = stub->evaluate(bigint_input(10), 10);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().message().find("invalid Arrow data") != std::string::npos) << result.status();
}

// Strings are checked as bytes: a VARCHAR that is not UTF-8 comes back as it is, as from the other UDFs.
TEST_F(WasmUdfTest, strings_need_not_be_utf8) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context(
            {TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor::create_varchar_type(100)));
    auto stub = create_wasm_call_stub(
            ctx.get(), compile(string_result_module({0, 2, 3}, std::string("\xff\xfe") + "A")), "result");
    ASSIGN_OR_ABORT(auto result, stub->evaluate(bigint_input(2), 2));
    ASSERT_EQ(result->size(), 2);
    ASSERT_EQ(result->get(0).get_slice(), Slice("\xff\xfe"));
    ASSERT_EQ(result->get(1).get_slice(), Slice("A"));
}

TEST_F(WasmUdfTest, missing_or_mistyped_symbol) {
    auto module = udf_module();
    for (const char* symbol : {"no_such_function", "bad_signature", "memory"}) {
        auto stub = create_wasm_call_stub(_ctx.get(), module, symbol);
        auto result = stub->evaluate(bigint_input(10), 10);
        ASSERT_FALSE(result.ok()) << symbol;
        ASSERT_TRUE(result.status().message().find(symbol) != std::string::npos) << result.status();
    }
}

// sr_alloc returns 0 when it has no memory for the input: the call fails instead of writing over address 0.
TEST_F(WasmUdfTest, failed_allocation_fails_the_call) {
    auto module = compile(R"((module
      (memory (export "memory") 1)
      (func (export "sr_alloc") (param i32) (result i32) (i32.const 0))
      (func (export "sr_free") (param i32 i32))
      (func (export "never_called") (param i32 i32) (result i32) unreachable)
    ))");
    ASSERT_NE(module, nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "never_called");
    auto st = stub->evaluate(bigint_input(10), 10).status();
    ASSERT_TRUE(st.is_mem_limit_exceeded()) << st;
    ASSERT_TRUE(st.message().find("cannot allocate") != std::string::npos) << st;
}

TEST_F(WasmUdfTest, invalid_modules) {
    // Not wasm at all.
    auto path = (_dir / "junk.wasm").string();
    std::ofstream(path) << "not a module";
    ASSERT_FALSE(compile_wasm_udf_module(path).ok());
    ASSERT_FALSE(compile_wasm_udf_module((_dir / "missing.wasm").string()).ok());

    // No sr_alloc / sr_free.
    auto st = compile_wasm_udf_module(write_module(R"((module (memory (export "memory") 1)))", "no_abi.wasm"));
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.status().message().find("sr_alloc") != std::string::npos) << st.status();

    // Imports something the BE does not provide.
    st = compile_wasm_udf_module(write_module(
            std::string("(module (import \"env\" \"host_fn\" (func))") + kPrelude + ")", "bad_import.wasm"));
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.status().message().find("WASI") != std::string::npos) << st.status();
}

class WasmModuleServiceTest : public WasmUdfTest {
protected:
    void SetUp() override {
        WasmUdfTest::SetUp();
        _saved_function_dir = config::user_function_dir;
        _saved_module_cache_mb = config::wasm_udf_module_cache_mb;
        _saved_disk_cache_mb = config::wasm_udf_disk_cache_mb;
        config::user_function_dir = (_dir / "udf").string();
    }

    void TearDown() override {
        config::user_function_dir = _saved_function_dir;
        config::wasm_udf_module_cache_mb = _saved_module_cache_mb;
        config::wasm_udf_disk_cache_mb = _saved_disk_cache_mb;
        WasmUdfTest::TearDown();
    }

    // A module whose content no other test uses, so that no module loaded before is shared.
    std::string unique_module(const std::string& name) {
        return write_module(std::string("(module") + kPrelude + kFunctions + "(func (export \"" + name + "\")))",
                            name + ".wasm");
    }

    static std::shared_ptr<WasmModule> wait_for(const std::shared_ptr<WasmModuleHandle>& handle) {
        auto module = handle->wait(60 * 1000);
        EXPECT_TRUE(module.ok()) << module.status();
        return module.ok() ? module.value() : nullptr;
    }

    std::string _saved_function_dir;
    int64_t _saved_module_cache_mb = 0;
    int64_t _saved_disk_cache_mb = 0;
};

// acquire() returns at once; the module is loaded on another thread, which then runs the callbacks.
TEST_F(WasmModuleServiceTest, loads_in_the_background_and_calls_back) {
    auto handle = acquire_wasm_udf_module(unique_module("background"));
    ASSERT_OK(handle.status());
    std::atomic<int> calls{0};
    std::thread::id caller;
    bool registered = (*handle)->add_ready_callback([&] {
        caller = std::this_thread::get_id();
        calls.fetch_add(1);
    });
    auto module = wait_for(*handle);
    ASSERT_NE(module, nullptr);
    ASSERT_TRUE((*handle)->is_ready());
    if (registered) {
        ASSERT_EQ(calls.load(), 1);
        ASSERT_NE(caller, std::this_thread::get_id());
    }
    // Once ready, a callback is refused rather than run.
    ASSERT_FALSE((*handle)->add_ready_callback([&] { calls.fetch_add(1); }));
    ASSERT_LE(calls.load(), 1);
    ASSERT_TRUE((*handle)->origin().find("compiled") != std::string::npos) << (*handle)->origin();

    auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
    ASSERT_OK(stub->evaluate(bigint_input(100), 100).status());
}

TEST_F(WasmModuleServiceTest, same_file_and_same_content_load_once) {
    auto path = unique_module("same_content");
    ASSIGN_OR_ABORT(auto first, acquire_wasm_udf_module(path));
    auto module = wait_for(first);
    ASSIGN_OR_ABORT(auto again, acquire_wasm_udf_module(path));
    ASSERT_EQ(first, again);

    // Another function with the same module.
    auto copy = (_dir / "copy.wasm").string();
    std::filesystem::copy_file(path, copy);
    ASSIGN_OR_ABORT(auto other, acquire_wasm_udf_module(copy));
    ASSERT_NE(other, first);
    ASSERT_EQ(wait_for(other), module);
    ASSERT_TRUE(other->origin().find("shared") != std::string::npos) << other->origin();
}

// Modules beyond wasm_udf_module_cache_mb leave memory, the least recently used first, and are loaded again when a
// later query needs them; a query that holds one keeps using it.
TEST_F(WasmModuleServiceTest, memory_cache_is_bounded) {
    config::wasm_udf_module_cache_mb = 0;
    auto path = unique_module("bounded");
    ASSIGN_OR_ABORT(auto first, acquire_wasm_udf_module(path));
    auto module = wait_for(first);
    ASSERT_NE(module, nullptr);
    ASSIGN_OR_ABORT(auto again, acquire_wasm_udf_module(path));
    ASSERT_NE(first, again);
    ASSERT_NE(wait_for(again), nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
    ASSERT_OK(stub->evaluate(bigint_input(100), 100).status());
}

// Two functions with the same module, called by one query, compile it once even when they load at the same time.
TEST_F(WasmModuleServiceTest, same_content_loading_at_once_compiles_once) {
    auto path = unique_module("at_once");
    auto copy = (_dir / "at_once_copy.wasm").string();
    std::filesystem::copy_file(path, copy);
    ASSIGN_OR_ABORT(auto first, acquire_wasm_udf_module(path));
    ASSIGN_OR_ABORT(auto second, acquire_wasm_udf_module(copy));
    ASSERT_EQ(wait_for(first), wait_for(second));
    int compiled = 0;
    for (const auto& handle : {first, second}) {
        compiled += handle->origin().find("compiled") != std::string::npos;
    }
    ASSERT_EQ(compiled, 1) << first->origin() << " / " << second->origin();
}

// A module compiled once is loaded from disk, not compiled, once it is no longer in memory.
TEST_F(WasmModuleServiceTest, disk_cache_outlives_memory) {
    // Nothing stays in memory beyond the queries that use it.
    config::wasm_udf_module_cache_mb = 0;
    auto path = unique_module("disk_cache");
    {
        ASSIGN_OR_ABORT(auto handle, acquire_wasm_udf_module(path));
        ASSERT_NE(wait_for(handle), nullptr);
        ASSERT_TRUE(handle->origin().find("compiled") != std::string::npos) << handle->origin();
    }
    auto cache_dir = std::filesystem::path(config::user_function_dir) / "wasm_cache";
    ASSERT_EQ(std::distance(std::filesystem::directory_iterator(cache_dir), {}), 1);

    ASSIGN_OR_ABORT(auto handle, acquire_wasm_udf_module(path));
    auto module = wait_for(handle);
    ASSERT_NE(module, nullptr);
    ASSERT_TRUE(handle->origin().find("disk cache") != std::string::npos) << handle->origin();
    auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
    ASSERT_OK(stub->evaluate(bigint_input(100), 100).status());
}

// A compiled module the engine does not accept is compiled again and replaced.
TEST_F(WasmModuleServiceTest, damaged_disk_cache_is_compiled_again) {
    config::wasm_udf_module_cache_mb = 0;
    auto path = unique_module("damaged");
    {
        ASSIGN_OR_ABORT(auto handle, acquire_wasm_udf_module(path));
        ASSERT_NE(wait_for(handle), nullptr);
    }
    auto cache_dir = std::filesystem::path(config::user_function_dir) / "wasm_cache";
    for (const auto& item : std::filesystem::directory_iterator(cache_dir)) {
        std::ofstream(item.path(), std::ios::binary | std::ios::trunc) << "not a compiled module";
    }
    ASSIGN_OR_ABORT(auto handle, acquire_wasm_udf_module(path));
    ASSERT_NE(wait_for(handle), nullptr);
    ASSERT_TRUE(handle->origin().find("compiled") != std::string::npos) << handle->origin();
}

TEST_F(WasmModuleServiceTest, disk_cache_can_be_turned_off) {
    config::wasm_udf_disk_cache_mb = 0;
    ASSIGN_OR_ABORT(auto handle, acquire_wasm_udf_module(unique_module("no_disk")));
    ASSERT_NE(wait_for(handle), nullptr);
    ASSERT_FALSE(std::filesystem::exists(std::filesystem::path(config::user_function_dir) / "wasm_cache"));
}

// A module that cannot be loaded fails the queries that wait for it, and those that come soon after.
TEST_F(WasmModuleServiceTest, failure_is_reported_and_remembered) {
    auto path = (_dir / "broken.wasm").string();
    std::ofstream(path, std::ios::binary) << "not wasm";
    ASSIGN_OR_ABORT(auto handle, acquire_wasm_udf_module(path));
    std::atomic<int> calls{0};
    bool registered = handle->add_ready_callback([&] { calls.fetch_add(1); });
    auto module = handle->wait(60 * 1000);
    ASSERT_TRUE(module.status().is_invalid_argument()) << module.status();
    ASSERT_TRUE(handle->is_ready());
    ASSERT_EQ(calls.load(), registered ? 1 : 0);
    ASSIGN_OR_ABORT(auto again, acquire_wasm_udf_module(path));
    ASSERT_EQ(again, handle);

    ASSIGN_OR_ABORT(auto missing, acquire_wasm_udf_module((_dir / "missing.wasm").string()));
    ASSERT_FALSE(missing->wait(60 * 1000).ok());
}

} // namespace

#else // STARROCKS_WITH_WASM_UDF

TEST(WasmUdfTest, not_built) {
    ASSERT_FALSE(wasm_udf_supported());
    auto module = compile_wasm_udf_module("/nonexistent.wasm");
    ASSERT_TRUE(module.status().is_not_supported()) << module.status();
    ASSERT_TRUE(acquire_wasm_udf_module("/nonexistent.wasm").status().is_not_supported());
}

#endif // STARROCKS_WITH_WASM_UDF

} // namespace starrocks
