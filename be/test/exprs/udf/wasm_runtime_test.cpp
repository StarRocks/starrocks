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

#ifdef STARROCKS_WITH_WASM_UDF

#include "exprs/udf/wasm/wasm_runtime.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>

#include "base/testutil/assert.h"
#include "common/config_udf_fwd.h"
#include "exprs/udf/wasm_test_util.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"

namespace starrocks {

namespace {

// Each function is one test's; none takes or returns anything unless its test says so.
constexpr const char* kModule = R"((module
  (memory (export "memory") 1)
  (func (export "nop"))
  (func (export "add") (param $a i32) (param $b i32) (result i32) (i32.add (local.get $a) (local.get $b)))
  (func (export "store") (param $at i32) (param $v i32) (i32.store (local.get $at) (local.get $v)))
  (func (export "trap") unreachable)
  (func (export "spin") (loop $forever (br $forever)))
  (func $down (param $n i32) (result i32) (i32.add (call $down (local.get $n)) (i32.const 1)))
  (func (export "recurse") (drop (call $down (i32.const 0))))
  ;; Grows the memory by 32 MiB. memory.grow returns -1 when it is refused.
  (func (export "grow") (if (i32.eq (memory.grow (i32.const 512)) (i32.const -1)) (then unreachable)))
))";

class WasmRuntimeTest : public ::testing::Test {
protected:
    void SetUp() override {
        _dir = std::filesystem::temp_directory_path() /
               ("wasm_runtime_test_" + std::to_string(::getpid()) + "_" +
                ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(_dir);
        _saved_max_memory_mb = config::wasm_udf_max_memory_mb;
        _saved_timeout_ms = config::wasm_udf_call_timeout_ms;
    }

    void TearDown() override {
        config::wasm_udf_max_memory_mb = _saved_max_memory_mb;
        config::wasm_udf_call_timeout_ms = _saved_timeout_ms;
        std::filesystem::remove_all(_dir);
    }

    StatusOr<std::shared_ptr<WasmModule>> compile(const std::string& wat) {
        auto path = (_dir / "module.wasm").string();
        std::ofstream(path, std::ios::binary) << wat_to_wasm(wat);
        return WasmModule::compile(path);
    }

    StatusOr<std::unique_ptr<WasmInstance>> instantiate(const std::string& wat, WasmInstance::Options options = {}) {
        ASSIGN_OR_RETURN(auto module, compile(wat));
        options.name = "test";
        return WasmInstance::create(std::move(module), std::move(options));
    }

    // Calls the function `name`, which takes and returns nothing.
    static Status call(WasmInstance* instance, std::string_view name) {
        ASSIGN_OR_RETURN(auto fn, instance->func(name, 0, 0));
        instance->start_call();
        return instance->call(fn, {});
    }

    std::filesystem::path _dir;
    int64_t _saved_max_memory_mb = 0;
    int64_t _saved_timeout_ms = 0;
};

TEST_F(WasmRuntimeTest, calls_and_memory) {
    ASSIGN_OR_ABORT(auto instance, instantiate(kModule));
    ASSIGN_OR_ABORT(auto add, instance->func("add", 2, 1));
    int32_t sum = 0;
    ASSERT_OK(instance->call(add, {40, 2}, &sum));
    ASSERT_EQ(42, sum);

    ASSIGN_OR_ABORT(auto store, instance->func("store", 2, 0));
    ASSERT_OK(instance->call(store, {1000, 0x01020304}));
    ASSIGN_OR_ABORT(const uint8_t* at, instance->bytes(1000, 4, "value"));
    int32_t value = 0;
    memcpy(&value, at, sizeof(value));
    ASSERT_EQ(0x01020304, value);

    // The memory is one page of 64 KiB.
    ASSERT_OK(instance->bytes(65532, 4, "value").status());
    ASSERT_FALSE(instance->bytes(65533, 4, "value").ok());
    ASSERT_FALSE(instance->bytes(-1, 4, "value").ok());
    ASSERT_FALSE(instance->bytes(0, -1, "value").ok());
}

TEST_F(WasmRuntimeTest, exports) {
    ASSIGN_OR_ABORT(auto module, compile(kModule));
    ASSERT_TRUE(module->exports("memory", WASM_EXTERN_MEMORY));
    ASSERT_TRUE(module->exports("nop", WASM_EXTERN_FUNC));
    ASSERT_FALSE(module->exports("nop", WASM_EXTERN_MEMORY));
    ASSERT_FALSE(module->exports("missing", WASM_EXTERN_FUNC));

    ASSIGN_OR_ABORT(auto instance, WasmInstance::create(module, {.name = "test"}));
    ASSIGN_OR_ABORT(auto missing, instance->find_func("missing", 0, 0));
    ASSERT_FALSE(missing.has_value());
    ASSERT_FALSE(instance->func("missing", 0, 0).ok());
    ASSERT_FALSE(instance->func("memory", 0, 0).ok());
    // Another signature is an error, not a missing function.
    ASSERT_FALSE(instance->find_func("add", 1, 1).ok());
}

TEST_F(WasmRuntimeTest, invalid_modules) {
    auto path = (_dir / "junk.wasm").string();
    std::ofstream(path) << "not a module";
    ASSERT_FALSE(WasmModule::compile(path).ok());
    ASSERT_FALSE(WasmModule::compile((_dir / "missing.wasm").string()).ok());

    // Imports something the BE does not provide.
    auto st = compile(R"((module (import "env" "host_fn" (func)) (memory (export "memory") 1)))").status();
    ASSERT_TRUE(st.message().find("WASI") != std::string::npos) << st;

    st = instantiate("(module)").status();
    ASSERT_TRUE(st.message().find("exports no memory") != std::string::npos) << st;

    // Only the exported memory is allowed: it is the one charged to the query.
    st = instantiate(R"((module (memory (export "memory") 1) (memory $hidden 1000)))").status();
    ASSERT_TRUE(st.message().find("cannot instantiate") != std::string::npos) << st;
}

TEST_F(WasmRuntimeTest, traps_fail_the_call_not_the_process) {
    ASSIGN_OR_ABORT(auto instance, instantiate(kModule));
    auto st = call(instance.get(), "trap");
    // The cause comes first, not the backtrace.
    ASSERT_TRUE(st.message().find("trapped: wasm `unreachable` instruction executed") != std::string::npos) << st;

    st = call(instance.get(), "recurse");
    std::string message(st.message());
    ASSERT_TRUE(message.find("trapped: call stack exhausted (wasm backtrace: ") != std::string::npos) << message;
    ASSERT_TRUE(message.find("more frames)") != std::string::npos) << message;
    ASSERT_LT(message.size(), 1000u) << message;

    ASSERT_OK(call(instance.get(), "nop"));
}

// The bytes past a memory's size, up to what it may grow to, cannot be reached, as with wasmtime's own memories.
TEST_F(WasmRuntimeTest, access_past_the_memory_traps) {
    for (const char* pages : {"1", "1 2"}) {
        ASSIGN_OR_ABORT(auto instance, instantiate(std::string("(module (memory (export \"memory\") ") + pages + R"()
          (func (export "peek")
            (drop (i32.load (i32.add (i32.mul (memory.size) (i32.const 65536)) (i32.const 16))))))
        )"));
        auto st = call(instance.get(), "peek");
        ASSERT_TRUE(st.message().find("out of bounds memory access") != std::string::npos) << pages << ": " << st;
    }
}

TEST_F(WasmRuntimeTest, long_call_times_out) {
    config::wasm_udf_call_timeout_ms = 100;
    ASSIGN_OR_ABORT(auto instance, instantiate(kModule));
    auto start = std::chrono::steady_clock::now();
    auto st = call(instance.get(), "spin");
    ASSERT_TRUE(st.is_time_out()) << st;
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(10));
}

TEST_F(WasmRuntimeTest, cancel_stops_a_running_call) {
    config::wasm_udf_call_timeout_ms = 0; // no timeout: only the cancel can stop the call
    std::atomic<bool> cancelled{false};
    ASSIGN_OR_ABORT(auto instance, instantiate(kModule, {.cancelled = &cancelled}));
    std::thread canceller([&cancelled] {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        cancelled = true;
    });
    auto start = std::chrono::steady_clock::now();
    auto st = call(instance.get(), "spin");
    canceller.join();
    ASSERT_TRUE(st.is_cancelled()) << st;
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(10));
}

TEST_F(WasmRuntimeTest, memory_limit_and_accounting) {
    MemTracker* process_wide = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker();
    ASSERT_NE(process_wide, nullptr);
    const int64_t before = process_wide->consumption();
    {
        // The compiled code is charged to the process-wide tracker, the memory to the instance's.
        ASSIGN_OR_ABORT(auto module, compile(kModule));
        ASSERT_GT(module->code_bytes(), 0);
        const int64_t with_code = process_wide->consumption();
        ASSERT_EQ(before + module->code_bytes(), with_code);
        auto tracker = std::make_shared<MemTracker>(-1, "instance");

        config::wasm_udf_max_memory_mb = 16;
        {
            ASSIGN_OR_ABORT(auto instance, WasmInstance::create(module, {.name = "test", .mem_tracker = tracker}));
            auto st = call(instance.get(), "grow");
            ASSERT_TRUE(st.message().find("trapped") != std::string::npos) << st;
        }
        ASSERT_EQ(0, tracker->consumption());

        config::wasm_udf_max_memory_mb = 64;
        {
            ASSIGN_OR_ABORT(auto instance, WasmInstance::create(module, {.name = "test", .mem_tracker = tracker}));
            ASSERT_OK(call(instance.get(), "grow"));
            // The 32 MiB the call grew stay charged while the instance lives.
            ASSERT_GE(tracker->consumption(), 32LL << 20);
            ASSERT_EQ(with_code, process_wide->consumption());
        }
        ASSERT_EQ(0, tracker->consumption());
    }
    ASSERT_EQ(before, process_wide->consumption());
}

// The memory grows only as far as the limit of its tracker lets it, while the call runs.
TEST_F(WasmRuntimeTest, memory_growth_stops_at_the_tracker_limit) {
    config::wasm_udf_max_memory_mb = 64;
    auto tracker = std::make_shared<MemTracker>(16LL << 20, "instance");
    ASSIGN_OR_ABORT(auto instance, instantiate(kModule, {.mem_tracker = tracker}));
    auto st = call(instance.get(), "grow");
    ASSERT_TRUE(st.is_mem_limit_exceeded()) << st;
    ASSERT_TRUE(st.message().find("could not grow its memory") != std::string::npos) << st;
    ASSERT_LT(tracker->consumption(), 16LL << 20);
    instance.reset();
    ASSERT_EQ(0, tracker->consumption());
}

TEST_F(WasmRuntimeTest, reactor_initialize_runs_first) {
    ASSIGN_OR_ABORT(auto instance, instantiate(R"((module
      (memory (export "memory") 1)
      (global $ready (mut i32) (i32.const 0))
      (func (export "_initialize") (global.set $ready (i32.const 1)))
      (func (export "probe") (if (i32.eqz (global.get $ready)) (then unreachable)))
    ))"));
    ASSERT_OK(call(instance.get(), "probe"));
}

TEST_F(WasmRuntimeTest, wasi_grants_nothing) {
    // A WASI module links, but cannot open files: there are no preopened directories.
    ASSIGN_OR_ABORT(auto instance, instantiate(R"((module
      (import "wasi_snapshot_preview1" "fd_prestat_get" (func $prestat (param i32 i32) (result i32)))
      (memory (export "memory") 1)
      ;; Fails the call unless fd 3, the first preopen, does not exist (errno 8, EBADF).
      (func (export "probe")
        (if (i32.ne (call $prestat (i32.const 3) (i32.const 512)) (i32.const 8)) (then unreachable)))
    ))"));
    ASSERT_OK(call(instance.get(), "probe"));
}

// WASI's poll_oneoff, through which a module sleeps, returns once its clock fires, and is stopped by the
// call timeout or a cancel like wasm code is.
TEST_F(WasmRuntimeTest, sleeping_in_wasi_is_stopped) {
    ASSIGN_OR_ABORT(auto module, compile(R"((module
      (import "wasi_snapshot_preview1" "poll_oneoff" (func $poll (param i32 i32 i32 i32) (result i32)))
      (memory (export "memory") 1)
      ;; One relative subscription to the monotonic clock, userdata 7, at 40000; the event at 40100.
      (func $sleep (param $ns i64) (result i32)
        (i64.store (i32.const 40000) (i64.const 7))
        (i32.store8 (i32.const 40008) (i32.const 0))
        (i32.store (i32.const 40016) (i32.const 1))
        (i64.store (i32.const 40024) (local.get $ns))
        (i64.store (i32.const 40032) (i64.const 0))
        (i32.store16 (i32.const 40040) (i32.const 0))
        (call $poll (i32.const 40000) (i32.const 40100) (i32.const 1) (i32.const 40200)))
      (func (export "nap")
        (if (i32.ne (call $sleep (i64.const 20000000)) (i32.const 0)) (then unreachable))
        (if (i32.ne (i32.load (i32.const 40200)) (i32.const 1)) (then unreachable))
        (if (i64.ne (i64.load (i32.const 40100)) (i64.const 7)) (then unreachable))
        (if (i32.ne (i32.load16_u (i32.const 40108)) (i32.const 0)) (then unreachable)))
      ;; Two fd subscriptions, read from and answered in the same buffer: stdout (userdata 1) is ready,
      ;; fd 9 (userdata 2) does not exist.
      (func (export "poll_fds")
        (i64.store (i32.const 40000) (i64.const 1))
        (i32.store8 (i32.const 40008) (i32.const 2))
        (i32.store (i32.const 40016) (i32.const 1))
        (i64.store (i32.const 40048) (i64.const 2))
        (i32.store8 (i32.const 40056) (i32.const 1))
        (i32.store (i32.const 40064) (i32.const 9))
        (if (i32.ne (call $poll (i32.const 40000) (i32.const 40000) (i32.const 2) (i32.const 40200)) (i32.const 0))
          (then unreachable))
        (if (i32.ne (i32.load (i32.const 40200)) (i32.const 2)) (then unreachable))
        (if (i64.ne (i64.load (i32.const 40000)) (i64.const 1)) (then unreachable))
        (if (i32.ne (i32.load16_u (i32.const 40008)) (i32.const 0)) (then unreachable))
        (if (i32.ne (i32.load8_u (i32.const 40010)) (i32.const 2)) (then unreachable))
        (if (i64.ne (i64.load (i32.const 40032)) (i64.const 2)) (then unreachable))
        (if (i32.ne (i32.load16_u (i32.const 40040)) (i32.const 8)) (then unreachable))
        (if (i32.ne (i32.load8_u (i32.const 40042)) (i32.const 1)) (then unreachable)))
      (func (export "oversleep")
        (drop (call $sleep (i64.const 600000000000))))
    ))"));
    auto run = [&module](const char* name, const std::atomic<bool>* cancelled = nullptr) -> Status {
        ASSIGN_OR_RETURN(auto instance, WasmInstance::create(module, {.name = "test", .cancelled = cancelled}));
        return call(instance.get(), name);
    };

    auto start = std::chrono::steady_clock::now();
    ASSERT_OK(run("nap"));
    ASSERT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(20));
    ASSERT_OK(run("poll_fds"));

    config::wasm_udf_call_timeout_ms = 200;
    start = std::chrono::steady_clock::now();
    auto st = run("oversleep");
    ASSERT_TRUE(st.is_time_out()) << st;
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(10));

    config::wasm_udf_call_timeout_ms = 0;
    std::atomic<bool> cancelled{false};
    std::thread canceller([&cancelled] {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        cancelled = true;
    });
    start = std::chrono::steady_clock::now();
    st = run("oversleep", &cancelled);
    canceller.join();
    ASSERT_TRUE(st.is_cancelled()) << st;
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(10));
}

} // namespace

} // namespace starrocks

#endif // STARROCKS_WITH_WASM_UDF
