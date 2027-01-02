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

#include "exprs/udf/wasm/wasm_runtime.h"

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <sys/mman.h>
#include <unistd.h>
#include <wasi.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <sstream>
#include <thread>
#include <vector>

#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "common/config_udf_fwd.h"
#include "common/logging.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/wasm_udf_metrics.h"

namespace starrocks {

namespace {

// The epoch advances on this period.
constexpr int64_t kEpochTickMs = 10;
// A running call stops this often, in epoch ticks, to see whether its query was cancelled
// or the call has run past wasm_udf_call_timeout_ms.
constexpr uint64_t kCheckTicks = 5;
// Room for one linear memory before it must move to grow. Without a guard region (see WasmEngine)
// a reservation smaller than 4 GiB costs explicit bounds checks either way; this only bounds the
// address space an instance takes, which the default (4 GiB plus guard) makes 4 GiB per instance.
constexpr uint64_t kMemoryReservation = 256ULL << 20;

std::string take_message(wasmtime_error_t* error, wasm_trap_t* trap) {
    wasm_byte_vec_t msg{};
    if (error != nullptr) {
        wasmtime_error_message(error, &msg);
        wasmtime_error_delete(error);
    } else if (trap != nullptr) {
        wasm_trap_message(trap, &msg);
        wasm_trap_delete(trap);
    }
    std::string s(msg.data, msg.size);
    // wasm_trap_message includes the terminating NUL in the vector.
    while (!s.empty() && s.back() == '\0') {
        s.pop_back();
    }
    if (msg.data != nullptr) {
        wasm_byte_vec_delete(&msg);
    }
    return s;
}

// A trap's message is a wasm backtrace of up to hundreds of lines followed by the cause ("Caused by:
// wasm trap: call stack exhausted"); a client shows only its start. Puts the cause first and keeps
// the innermost frames.
std::string summarize_trap(const std::string& message) {
    constexpr size_t kMaxFrames = 5;
    std::string cause = message;
    if (size_t at = message.rfind("Caused by:"); at != std::string::npos) {
        cause = message.substr(at + strlen("Caused by:"));
    }
    auto trim = [](std::string& t) {
        size_t b = t.find_first_not_of(" \t\n");
        size_t e = t.find_last_not_of(" \t\n");
        t = b == std::string::npos ? std::string() : t.substr(b, e - b + 1);
    };
    trim(cause);
    if (cause.rfind("wasm trap: ", 0) == 0) {
        cause = cause.substr(strlen("wasm trap: "));
    }
    // Frames look like "    3:   0x1c2 - module.wasm!function".
    std::vector<std::string> frames;
    size_t num_frames = 0;
    std::istringstream lines(message);
    for (std::string line; std::getline(lines, line);) {
        size_t colon = line.find(':');
        size_t dash = line.find(" - ");
        if (colon == std::string::npos || dash == std::string::npos || dash < colon) {
            continue;
        }
        std::string index = line.substr(0, colon);
        trim(index);
        if (index.empty() || index.find_first_not_of("0123456789") != std::string::npos) {
            continue;
        }
        ++num_frames;
        if (frames.size() < kMaxFrames) {
            std::string frame = line.substr(dash + 3);
            trim(frame);
            frames.push_back(std::move(frame));
        }
    }
    if (frames.empty()) {
        return cause;
    }
    std::string summary = cause + " (wasm backtrace: " + fmt::format("{}", fmt::join(frames, ", "));
    if (num_frames > frames.size()) {
        summary += fmt::format(", ... {} more frames", num_frames - frames.size());
    }
    return summary + ")";
}

} // namespace

// What the calls into one instance are checked against: the data of the instance's store, so that the
// epoch callback, the WASI calls that wait and the instance's linear memory find it.
struct WasmStoreState {
    enum class Stop { NONE, CANCELLED, TIMED_OUT, MEMORY_LIMIT_EXCEEDED };

    std::string name;
    // The query's cancellation flag; the fragment outlives its stubs.
    const std::atomic<bool>* cancelled = nullptr;
    // Charged with the instance's linear memory; nullptr for the process-level wasm_udf tracker.
    std::shared_ptr<MemTracker> mem_tracker;
    int64_t timeout_ms = 0;
    int64_t deadline_ms = 0;
    // Why the last call was stopped, if it was.
    Stop stopped = Stop::NONE;
    // Why a memory could not grow, when stopped is MEMORY_LIMIT_EXCEEDED.
    std::string memory_error;

    // Arms the checks for the next call: the call stops when the query is cancelled or after
    // wasm_udf_call_timeout_ms.
    void start_call() {
        stopped = Stop::NONE;
        timeout_ms = config::wasm_udf_call_timeout_ms;
        deadline_ms = timeout_ms > 0 ? MonotonicMillis() + timeout_ms : std::numeric_limits<int64_t>::max();
    }

    // Whether the running call must stop now; if so, records why.
    bool should_stop() {
        if (cancelled != nullptr && cancelled->load(std::memory_order_acquire)) {
            stopped = Stop::CANCELLED;
        } else if (MonotonicMillis() >= deadline_ms) {
            stopped = Stop::TIMED_OUT;
        } else {
            return false;
        }
        return true;
    }
};

// The state of the store whose wasm this thread is running or instantiating. Wasmtime creates a linear
// memory without saying for which store, but always on the thread that instantiates or runs it.
namespace {

thread_local WasmStoreState* tls_store_state = nullptr;

class ScopedStoreState {
public:
    explicit ScopedStoreState(WasmStoreState* state) : _saved(tls_store_state) { tls_store_state = state; }
    ~ScopedStoreState() { tls_store_state = _saved; }

private:
    WasmStoreState* _saved;
};

// A linear memory of an instance, made by this BE instead of wasmtime: wasmtime maps linear memory outside
// the malloc hook, so no mem tracker would see it. This one charges its pages to the instance's tracker (see
// WasmStoreState::mem_tracker) as it grows, and refuses to grow past a limit of that tracker or of its
// ancestors (the query, its resource group, the process), so that a running call cannot take more than its
// query may: memory.grow then returns -1 to the guest. The charge is released with the instance.
class WasmLinearMemory {
public:
    static wasmtime_error_t* create(void* /*env*/, const wasmtime_memory_request_t* request,
                                    wasmtime_linear_memory_t* memory_ret) {
        auto* memory = new WasmLinearMemory(tls_store_state, request);
        if (wasmtime_error_t* err = memory->_init(request->minimum)) {
            delete memory;
            return err;
        }
        memory_ret->env = memory;
        memory_ret->get_memory = &WasmLinearMemory::_get;
        memory_ret->grow_memory = &WasmLinearMemory::_grow;
        memory_ret->finalizer = [](void* env) { delete static_cast<WasmLinearMemory*>(env); };
        return nullptr;
    }

    ~WasmLinearMemory() {
        if (_base != nullptr) {
            munmap(_base, _capacity + _guard);
        }
        if (_tracker != nullptr && _charged > 0) {
            _tracker->release(_charged);
            WasmUdfMetrics::instance().instance_memory_bytes.increment(-_charged);
        }
    }

private:
    WasmLinearMemory(WasmStoreState* state, const wasmtime_memory_request_t* request)
            : _state(state),
              _owned_tracker(state != nullptr ? state->mem_tracker : nullptr),
              _tracker(_owned_tracker != nullptr ? _owned_tracker.get()
                                                 : RuntimeEnv::GetInstance()->wasm_udf_mem_tracker()),
              _maximum(request->maximum),
              _guard(request->guard_size_in_bytes) {
        // Room to grow in place: what wasmtime asks to reserve, which is all of a memory that must not move.
        _capacity =
                std::max(_page_round(std::max(request->minimum, std::min(request->reserved_size_in_bytes, _maximum))),
                         _page_round(1));
    }

    static size_t _page_round(size_t bytes) {
        static const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
        return (bytes + page - 1) / page * page;
    }

    // Reserves `capacity` bytes and the guard after them, inaccessible and taking no memory, as wasmtime's
    // own memories do; _open() makes the first bytes accessible.
    wasmtime_error_t* _map(size_t capacity, uint8_t** base) const {
        void* p = mmap(nullptr, capacity + _guard, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (p == MAP_FAILED) {
            return wasmtime_error_new(fmt::format("cannot reserve {} bytes of WebAssembly memory", capacity).c_str());
        }
        *base = static_cast<uint8_t*>(p);
        return nullptr;
    }

    // Makes the first `size` bytes of the mapping at `base` readable and writable.
    static wasmtime_error_t* _open(uint8_t* base, size_t size) {
        size_t bytes = _page_round(size);
        if (bytes > 0 && mprotect(base, bytes, PROT_READ | PROT_WRITE) != 0) {
            return wasmtime_error_new(fmt::format("cannot commit {} bytes of WebAssembly memory", bytes).c_str());
        }
        return nullptr;
    }

    wasmtime_error_t* _init(size_t size) {
        if (wasmtime_error_t* err = _charge(size)) {
            return err;
        }
        _size = size;
        if (wasmtime_error_t* err = _map(_capacity, &_base)) {
            _base = nullptr;
            return err;
        }
        return _open(_base, size);
    }

    // Charges `bytes` more to the tracker, or records that a limit refused them.
    wasmtime_error_t* _charge(size_t bytes) {
        if (_tracker == nullptr || bytes == 0) {
            return nullptr;
        }
        if (MemTracker* exceeded = _tracker->try_consume(static_cast<int64_t>(bytes))) {
            std::string message =
                    exceeded->err_msg(fmt::format("WebAssembly UDF {} could not grow its memory to {} bytes.",
                                                  _state != nullptr ? _state->name : "", _size + bytes));
            if (_state != nullptr) {
                _state->stopped = WasmStoreState::Stop::MEMORY_LIMIT_EXCEEDED;
                _state->memory_error = message;
            }
            return wasmtime_error_new(message.c_str());
        }
        _charged += static_cast<int64_t>(bytes);
        WasmUdfMetrics::instance().instance_memory_bytes.increment(static_cast<int64_t>(bytes));
        return nullptr;
    }

    void _uncharge(size_t bytes) {
        if (_tracker != nullptr && bytes > 0) {
            _tracker->release(static_cast<int64_t>(bytes));
            _charged -= static_cast<int64_t>(bytes);
            WasmUdfMetrics::instance().instance_memory_bytes.increment(-static_cast<int64_t>(bytes));
        }
    }

    static uint8_t* _get(void* env, size_t* byte_size, size_t* byte_capacity) {
        auto* memory = static_cast<WasmLinearMemory*>(env);
        *byte_size = memory->_size;
        *byte_capacity = memory->_capacity;
        return memory->_base;
    }

    static wasmtime_error_t* _grow(void* env, size_t new_size) {
        auto* memory = static_cast<WasmLinearMemory*>(env);
        if (new_size <= memory->_size) {
            return nullptr;
        }
        if (wasmtime_error_t* err = memory->_charge(new_size - memory->_size)) {
            return err;
        }
        if (new_size <= memory->_capacity) {
            if (wasmtime_error_t* err = _open(memory->_base, new_size)) {
                memory->_uncharge(new_size - memory->_size);
                return err;
            }
        } else {
            // Move to a larger mapping; wasmtime reads the new base back. Only memories allowed to move get here.
            size_t capacity = _page_round(
                    std::min(std::max(new_size, memory->_capacity * 2), std::max(new_size, memory->_maximum)));
            uint8_t* base = nullptr;
            wasmtime_error_t* err = memory->_map(capacity, &base);
            if (err == nullptr && (err = _open(base, new_size)) != nullptr) {
                munmap(base, capacity + memory->_guard);
            }
            if (err != nullptr) {
                memory->_uncharge(new_size - memory->_size);
                return err;
            }
            memcpy(base, memory->_base, memory->_size);
            munmap(memory->_base, memory->_capacity + memory->_guard);
            memory->_base = base;
            memory->_capacity = capacity;
        }
        memory->_size = new_size;
        return nullptr;
    }

    // Valid while wasm of its store runs, which is the only time it grows.
    WasmStoreState* const _state;
    const std::shared_ptr<MemTracker> _owned_tracker;
    MemTracker* const _tracker;
    const size_t _maximum;
    const size_t _guard;
    uint8_t* _base = nullptr;
    size_t _size = 0;
    size_t _capacity = 0;
    int64_t _charged = 0;
};

// wasi_snapshot_preview1.poll_oneoff, in place of the one of WASI: that one blocks the thread for as long
// as a clock subscription asks, and neither wasm_udf_call_timeout_ms nor a cancel can stop it, as the epoch
// is only checked in wasm code. This one waits in slices of an epoch tick and stops the call as the epoch
// callback does. The BE grants no files but stdio, which never blocks, so a subscription to a file descriptor
// is answered at once.
wasm_trap_t* wasi_poll_oneoff(void* /*env*/, wasmtime_caller_t* caller, const wasmtime_val_t* args, size_t /*nargs*/,
                              wasmtime_val_t* results, size_t /*nresults*/) {
    // The layouts and codes of WASI preview 1.
    constexpr size_t kSubscriptionSize = 48;
    constexpr size_t kEventSize = 32;
    constexpr uint8_t kEventClock = 0;
    constexpr uint8_t kEventFdWrite = 2;
    constexpr uint32_t kClockRealtime = 0;
    constexpr uint32_t kClockMonotonic = 1;
    constexpr uint16_t kAbsoluteTime = 1;
    constexpr uint16_t kErrnoBadf = 8;
    constexpr int32_t kErrnoFault = 21;
    constexpr uint16_t kErrnoInval = 28;

    constexpr std::string_view kMemory = WasmInstance::kMemoryExport;

    results[0].kind = WASMTIME_I32;
    auto fail = [&](int32_t errno_value) {
        results[0].of.i32 = errno_value;
        return nullptr;
    };
    wasmtime_context_t* cx = wasmtime_caller_context(caller);
    auto* state = static_cast<WasmStoreState*>(wasmtime_context_get_data(cx));
    wasmtime_extern_t item;
    if (!wasmtime_caller_export_get(caller, kMemory.data(), kMemory.size(), &item) ||
        item.kind != WASMTIME_EXTERN_MEMORY) {
        return fail(kErrnoFault);
    }
    const uint64_t in = static_cast<uint32_t>(args[0].of.i32);
    const uint64_t out = static_cast<uint32_t>(args[1].of.i32);
    const uint64_t n = static_cast<uint32_t>(args[2].of.i32);
    const uint64_t nevents_at = static_cast<uint32_t>(args[3].of.i32);
    const size_t size = wasmtime_memory_data_size(cx, &item.of.memory);
    if (n == 0) {
        return fail(kErrnoInval);
    }
    if (in + n * kSubscriptionSize > size || out + n * kEventSize > size || nevents_at + sizeof(uint32_t) > size) {
        return fail(kErrnoFault);
    }

    // Read every subscription before writing any event: the guest may pass the same buffer for both.
    struct Subscription {
        uint64_t userdata;
        uint8_t tag;
        // How long it waits before it is ready; 0 for one that is ready now, maybe with an error.
        int64_t wait_ns;
        uint16_t error;
    };
    std::vector<Subscription> subs(n);
    int64_t wait_ns = std::numeric_limits<int64_t>::max();
    for (uint64_t i = 0; i < n; ++i) {
        const uint8_t* at = wasmtime_memory_data(cx, &item.of.memory) + in + i * kSubscriptionSize;
        Subscription& sub = subs[i];
        memcpy(&sub.userdata, at, sizeof(sub.userdata));
        sub.tag = at[8];
        sub.wait_ns = 0;
        sub.error = 0;
        if (sub.tag > kEventFdWrite) {
            return fail(kErrnoInval);
        }
        if (sub.tag == kEventClock) {
            uint32_t clock_id;
            uint64_t timeout;
            uint16_t flags;
            memcpy(&clock_id, at + 16, sizeof(clock_id));
            memcpy(&timeout, at + 24, sizeof(timeout));
            memcpy(&flags, at + 40, sizeof(flags));
            const auto ns = static_cast<int64_t>(std::min<uint64_t>(timeout, std::numeric_limits<int64_t>::max()));
            if (clock_id > kClockMonotonic) {
                sub.error = kErrnoInval; // only the realtime and monotonic clocks
            } else if (flags & kAbsoluteTime) {
                timespec now;
                clock_gettime(clock_id == kClockRealtime ? CLOCK_REALTIME : CLOCK_MONOTONIC, &now);
                sub.wait_ns = std::max<int64_t>(0, ns - (now.tv_sec * 1000000000LL + now.tv_nsec));
            } else {
                sub.wait_ns = ns;
            }
        } else {
            // Only stdio exists: stdin is empty and the output is discarded, so both are always ready.
            uint32_t fd;
            memcpy(&fd, at + 16, sizeof(fd));
            sub.error = fd <= 2 ? 0 : kErrnoBadf;
        }
        wait_ns = std::min(wait_ns, sub.wait_ns);
    }

    const auto until = std::chrono::steady_clock::now() + std::chrono::nanoseconds(wait_ns);
    for (auto now = std::chrono::steady_clock::now(); now < until; now = std::chrono::steady_clock::now()) {
        if (state != nullptr && state->should_stop()) {
            constexpr std::string_view kStopped = "WebAssembly UDF call stopped";
            return wasmtime_trap_new(kStopped.data(), kStopped.size());
        }
        std::this_thread::sleep_for(
                std::min<std::chrono::steady_clock::duration>(until - now, std::chrono::milliseconds(kEpochTickMs)));
    }

    uint8_t* memory = wasmtime_memory_data(cx, &item.of.memory);
    uint32_t nevents = 0;
    for (const Subscription& sub : subs) {
        if (sub.wait_ns > wait_ns) {
            continue;
        }
        uint8_t* event = memory + out + nevents * kEventSize;
        memset(event, 0, kEventSize);
        memcpy(event, &sub.userdata, sizeof(sub.userdata));
        memcpy(event + 8, &sub.error, sizeof(sub.error));
        event[10] = sub.tag;
        ++nevents;
    }
    memcpy(memory + nevents_at, &nevents, sizeof(nevents));
    results[0].of.i32 = 0;
    return nullptr;
}

// The engine every module is compiled for. Its settings fit wasm into the BE process:
// - no signal-based traps: out-of-bounds accesses are caught by explicit checks, so wasmtime installs
//   no SIGSEGV handler next to the BE's crash handler and the JVM's;
// - no guard region and a bounded reservation (kMemoryReservation): an instance takes hundreds of MB
//   of address space instead of more than 4 GiB;
// - parallel compilation: one module's functions compile on wasmtime's own threads (about 9x faster for
//   a module of 15 MB). Those threads have no mem tracker, so the process tracker gets what they allocate,
//   as it gets what the compiling thread allocates (see WasmModule::compile);
// - epoch interruption: a call that runs past wasm_udf_call_timeout_ms is stopped;
// - linear memories made by WasmLinearMemory, charged to their query as they grow. wasmtime initializes
//   such memories by copying the data segments, not by mapping them copy-on-write: an instance of a Go
//   module, whose initial memory is about 8 MB, takes about 6 ms and 4 MB more to make.
class WasmEngine {
public:
    static WasmEngine& instance() {
        // Never destroyed: modules cached by UserFunctionCache may outlive any static destructor.
        static auto* engine = new WasmEngine();
        return *engine;
    }

    wasm_engine_t* get() const { return _engine; }

private:
    WasmEngine() {
        wasm_config_t* config = wasm_config_new();
        wasmtime_config_signals_based_traps_set(config, false);
        wasmtime_config_memory_guard_size_set(config, 0);
        wasmtime_config_memory_reservation_set(config, kMemoryReservation);
        wasmtime_config_parallel_compilation_set(config, true);
        wasmtime_config_epoch_interruption_set(config, true);
        wasmtime_memory_creator_t memory_creator{nullptr, &WasmLinearMemory::create, nullptr};
        wasmtime_config_host_memory_creator_set(config, &memory_creator);
        _engine = wasm_engine_new_with_config(config);
        _ticker = std::thread([engine = _engine] {
            while (true) {
                std::this_thread::sleep_for(std::chrono::milliseconds(kEpochTickMs));
                wasmtime_engine_increment_epoch(engine);
            }
        });
        _ticker.detach();
    }

    wasm_engine_t* _engine = nullptr;
    std::thread _ticker;
};

// Whether `func` takes `params` i32s and returns `results` i32s.
bool has_i32_signature(wasmtime_context_t* cx, const wasmtime_func_t& func, size_t params, size_t results) {
    wasm_functype_t* type = wasmtime_func_type(cx, &func);
    const wasm_valtype_vec_t* p = wasm_functype_params(type);
    const wasm_valtype_vec_t* r = wasm_functype_results(type);
    bool ok = p->size == params && r->size == results;
    for (size_t i = 0; ok && i < p->size; ++i) {
        ok = wasm_valtype_kind(p->data[i]) == WASM_I32;
    }
    for (size_t i = 0; ok && i < r->size; ++i) {
        ok = wasm_valtype_kind(r->data[i]) == WASM_I32;
    }
    wasm_functype_delete(type);
    return ok;
}

StatusOr<std::vector<uint8_t>> read_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return Status::InternalError(fmt::format("cannot open WebAssembly UDF module {}", path));
    }
    return std::vector<uint8_t>((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

// Links `module` against WASI preview 1, so that modules built for wasm32-wasip1 (Rust std, wasi-sdk, Go) link; what
// each store's WASI context allows is decided at instantiation, and it allows nothing. Its only call that can wait is
// replaced by one that a timeout or a cancel stops.
StatusOr<wasmtime_instance_pre_t*> link_wasi(wasmtime_module_t* module, const std::string& path) {
    wasmtime_linker_t* linker = wasmtime_linker_new(WasmEngine::instance().get());
    wasmtime_linker_allow_shadowing(linker, true);
    wasmtime_error_t* err = wasmtime_linker_define_wasi(linker);
    if (err == nullptr) {
        wasm_valtype_t* params[] = {wasm_valtype_new_i32(), wasm_valtype_new_i32(), wasm_valtype_new_i32(),
                                    wasm_valtype_new_i32()};
        wasm_valtype_t* returns[] = {wasm_valtype_new_i32()};
        wasm_valtype_vec_t param_vec;
        wasm_valtype_vec_t result_vec;
        wasm_valtype_vec_new(&param_vec, std::size(params), params);
        wasm_valtype_vec_new(&result_vec, std::size(returns), returns);
        wasm_functype_t* type = wasm_functype_new(&param_vec, &result_vec);
        constexpr std::string_view kWasi = "wasi_snapshot_preview1";
        constexpr std::string_view kPollOneoff = "poll_oneoff";
        err = wasmtime_linker_define_func(linker, kWasi.data(), kWasi.size(), kPollOneoff.data(), kPollOneoff.size(),
                                          type, &wasi_poll_oneoff, nullptr, nullptr);
        wasm_functype_delete(type);
    }
    wasmtime_instance_pre_t* pre = nullptr;
    if (err == nullptr) {
        err = wasmtime_linker_instantiate_pre(linker, module, &pre);
    }
    wasmtime_linker_delete(linker);
    if (err != nullptr) {
        return Status::InvalidArgument(
                fmt::format("WebAssembly UDF module {} imports something other than WASI preview 1: {}", path,
                            take_message(err, nullptr)));
    }
    return pre;
}

// The size of the compiled code of `module`, which wasmtime maps outside the malloc hook; 0 if it cannot be measured.
int64_t measure_code(wasmtime_module_t* module, const std::string& path) {
    wasm_byte_vec_t serialized{};
    if (wasmtime_error_t* err = wasmtime_module_serialize(module, &serialized); err != nullptr) {
        LOG(WARNING) << "cannot measure WebAssembly UDF module " << path << ": " << take_message(err, nullptr);
        return 0;
    }
    auto size = static_cast<int64_t>(serialized.size);
    wasm_byte_vec_delete(&serialized);
    return size;
}

} // namespace

StatusOr<std::shared_ptr<WasmModule>> WasmModule::compile(const std::string& path) {
    ASSIGN_OR_RETURN(auto bytes, read_file(path));
    return compile(bytes, path);
}

StatusOr<std::shared_ptr<WasmModule>> WasmModule::compile(const std::vector<uint8_t>& bytes, const std::string& path) {
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(RuntimeEnv::GetInstance()->process_mem_tracker());
    wasmtime_module_t* module = nullptr;
    if (wasmtime_error_t* err =
                wasmtime_module_new(WasmEngine::instance().get(), bytes.data(), bytes.size(), &module)) {
        return Status::InvalidArgument(
                fmt::format("invalid WebAssembly UDF module {}: {}", path, take_message(err, nullptr)));
    }
    return _link(module, path, measure_code(module, path));
}

StatusOr<std::shared_ptr<WasmModule>> WasmModule::load(const std::string& file) {
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(RuntimeEnv::GetInstance()->process_mem_tracker());
    std::error_code ec;
    auto size = static_cast<int64_t>(std::filesystem::file_size(file, ec));
    if (ec) {
        return Status::NotFound(fmt::format("cannot read compiled WebAssembly UDF module {}: {}", file, ec.message()));
    }
    wasmtime_module_t* module = nullptr;
    if (wasmtime_error_t* err = wasmtime_module_deserialize_file(WasmEngine::instance().get(), file.c_str(), &module)) {
        return Status::Corruption(
                fmt::format("cannot load compiled WebAssembly UDF module {}: {}", file, take_message(err, nullptr)));
    }
    return _link(module, file, size);
}

StatusOr<std::shared_ptr<WasmModule>> WasmModule::_link(wasmtime_module_t* module, const std::string& path,
                                                        int64_t code_bytes) {
    auto pre = link_wasi(module, path);
    if (!pre.ok()) {
        wasmtime_module_delete(module);
        return pre.status();
    }
    return std::shared_ptr<WasmModule>(new WasmModule(module, *pre, code_bytes));
}

Status WasmModule::save(const std::string& file) const {
    wasm_byte_vec_t serialized{};
    if (wasmtime_error_t* err = wasmtime_module_serialize(_module, &serialized)) {
        return Status::InternalError(
                fmt::format("cannot serialize WebAssembly UDF module: {}", take_message(err, nullptr)));
    }
    DeferOp free_serialized([&] { wasm_byte_vec_delete(&serialized); });
    std::error_code ec;
    std::filesystem::create_directories(std::filesystem::path(file).parent_path(), ec);
    const std::string tmp = fmt::format("{}.tmp.{}", file, static_cast<uint64_t>(pthread_self()));
    {
        std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
        out.write(serialized.data, static_cast<std::streamsize>(serialized.size));
        out.close();
        if (!out) {
            std::filesystem::remove(tmp, ec);
            return Status::IOError(fmt::format("cannot write {}", tmp));
        }
    }
    std::filesystem::rename(tmp, file, ec);
    if (ec) {
        std::filesystem::remove(tmp, ec);
        return Status::IOError(fmt::format("cannot write {}: {}", file, ec.message()));
    }
    return Status::OK();
}

WasmModule::WasmModule(wasmtime_module_t* module, wasmtime_instance_pre_t* pre, int64_t code_bytes)
        : _module(module), _pre(pre), _code_bytes(code_bytes) {
    if (MemTracker* tracker = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker(); tracker != nullptr) {
        tracker->consume(_code_bytes);
    }
}

WasmModule::~WasmModule() {
    wasmtime_instance_pre_delete(_pre);
    wasmtime_module_delete(_module);
    if (MemTracker* tracker = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker(); tracker != nullptr) {
        tracker->release(_code_bytes);
    }
}

bool WasmModule::exports(std::string_view name, wasm_externkind_t kind) const {
    wasm_exporttype_vec_t exports;
    wasmtime_module_exports(_module, &exports);
    bool found = false;
    for (size_t i = 0; i < exports.size; ++i) {
        const wasm_name_t* n = wasm_exporttype_name(exports.data[i]);
        if (std::string_view(n->data, n->size) == name) {
            found = wasm_externtype_kind(wasm_exporttype_type(exports.data[i])) == kind;
            break;
        }
    }
    wasm_exporttype_vec_delete(&exports);
    return found;
}

WasmInstance::WasmInstance(std::shared_ptr<WasmModule> module, Options options)
        : _module(std::move(module)), _name(std::move(options.name)), _state(std::make_unique<WasmStoreState>()) {
    _state->name = _name;
    _state->cancelled = options.cancelled;
    _state->mem_tracker = std::move(options.mem_tracker);
}

WasmInstance::~WasmInstance() {
    if (_store != nullptr) {
        wasmtime_store_delete(_store);
    }
}

StatusOr<std::unique_ptr<WasmInstance>> WasmInstance::create(std::shared_ptr<WasmModule> module, Options options) {
    std::unique_ptr<WasmInstance> instance(new WasmInstance(std::move(module), std::move(options)));
    RETURN_IF_ERROR(instance->_init());
    return instance;
}

Status WasmInstance::_init() {
    _store = wasmtime_store_new(WasmEngine::instance().get(), _state.get(), nullptr);
    _cx = wasmtime_store_context(_store);
    int64_t max_memory = config::wasm_udf_max_memory_mb << 20;
    // Bound linear memory, and allow one: the one the BE reads, and which WasmLinearMemory charges to the query.
    // Leave the other limits (tables, instances) at their defaults.
    wasmtime_store_limiter(_store, max_memory > 0 ? max_memory : -1, -1, -1, -1, 1);
    // Nothing is granted: no preopened directories, environment or arguments, and stdio goes nowhere.
    if (wasmtime_error_t* err = wasmtime_context_set_wasi(_cx, wasi_config_new())) {
        return Status::InternalError(
                fmt::format("cannot set up WASI for WebAssembly UDF {}: {}", _name, take_message(err, nullptr)));
    }
    // Called on the thread running the guest each time it reaches its epoch deadline: stops the call by returning
    // an error, or lets it run kCheckTicks more.
    auto on_deadline = [](const wasmtime_context_t*, void* data, uint64_t* delta,
                          wasmtime_update_deadline_kind_t* kind) -> wasmtime_error_t* {
        if (static_cast<WasmStoreState*>(data)->should_stop()) {
            return wasmtime_error_new("WebAssembly UDF call stopped");
        }
        *delta = kCheckTicks;
        *kind = WASMTIME_UPDATE_DEADLINE_CONTINUE;
        return nullptr;
    };
    wasmtime_store_epoch_deadline_callback(_store, on_deadline, _state.get(), nullptr);
    start_call();
    wasm_trap_t* trap = nullptr;
    wasmtime_error_t* err = nullptr;
    {
        ScopedStoreState scoped(_state.get());
        err = wasmtime_instance_pre_instantiate(_module->instance_pre(), _cx, &_instance, &trap);
    }
    if (err != nullptr || trap != nullptr) {
        std::string message = take_message(err, trap);
        return _stopped_or(
                Status::RuntimeError(fmt::format("cannot instantiate WebAssembly UDF {}: {}", _name, message)));
    }

    wasmtime_extern_t item;
    if (!wasmtime_instance_export_get(_cx, &_instance, kMemoryExport.data(), kMemoryExport.size(), &item) ||
        item.kind != WASMTIME_EXTERN_MEMORY) {
        return Status::InvalidArgument(fmt::format("WebAssembly UDF module exports no memory '{}'", kMemoryExport));
    }
    _memory = item.of.memory;
    // A WASI reactor (wasi-sdk C/C++, Rust cdylib) runs its static constructors in _initialize, which must be called
    // once before any other export.
    ASSIGN_OR_RETURN(auto initialize, find_func("_initialize", 0, 0));
    if (initialize.has_value()) {
        RETURN_IF_ERROR(call(*initialize, {}));
    }
    return Status::OK();
}

StatusOr<std::optional<wasmtime_func_t>> WasmInstance::find_func(std::string_view name, size_t params, size_t results) {
    wasmtime_extern_t item;
    if (!wasmtime_instance_export_get(_cx, &_instance, name.data(), name.size(), &item) ||
        item.kind != WASMTIME_EXTERN_FUNC) {
        return std::nullopt;
    }
    if (!has_i32_signature(_cx, item.of.func, params, results)) {
        return Status::InvalidArgument(
                fmt::format("WebAssembly UDF function '{}' must take {} i32 parameters and return {} i32 results", name,
                            params, results));
    }
    return item.of.func;
}

StatusOr<wasmtime_func_t> WasmInstance::func(std::string_view name, size_t params, size_t results) {
    ASSIGN_OR_RETURN(auto fn, find_func(name, params, results));
    if (!fn.has_value()) {
        return Status::InvalidArgument(fmt::format("WebAssembly UDF module exports no function '{}'", name));
    }
    return *fn;
}

void WasmInstance::start_call() {
    _state->start_call();
    wasmtime_context_set_epoch_deadline(_cx, kCheckTicks);
}

Status WasmInstance::call(const wasmtime_func_t& fn, std::initializer_list<int32_t> args, int32_t* result) {
    DCHECK_LE(args.size(), 2);
    wasmtime_val_t params[2];
    size_t n = 0;
    for (int32_t a : args) {
        params[n].kind = WASMTIME_I32;
        params[n++].of.i32 = a;
    }
    wasmtime_val_t ret;
    wasm_trap_t* trap = nullptr;
    wasmtime_error_t* err = nullptr;
    // A growth refused in an earlier call that the module got over explains nothing about this one.
    _state->stopped = WasmStoreState::Stop::NONE;
    {
        ScopedStoreState scoped(_state.get());
        err = wasmtime_func_call(_cx, &fn, params, n, &ret, result != nullptr ? 1 : 0, &trap);
    }
    if (err == nullptr && trap == nullptr) {
        if (result != nullptr) {
            *result = ret.of.i32;
        }
        return Status::OK();
    }
    // The epoch callback or a waiting WASI call stopped the call, or the memory could not grow and the module gave
    // up, or it trapped.
    std::string message = take_message(err, trap);
    return _stopped_or(
            Status::RuntimeError(fmt::format("WebAssembly UDF {} trapped: {}", _name, summarize_trap(message))));
}

Status WasmInstance::_stopped_or(Status otherwise) const {
    switch (_state->stopped) {
    case WasmStoreState::Stop::CANCELLED:
        return Status::Cancelled(fmt::format("WebAssembly UDF {} stopped: the query was cancelled", _name));
    case WasmStoreState::Stop::TIMED_OUT:
        return Status::TimedOut(fmt::format("WebAssembly UDF {} ran longer than wasm_udf_call_timeout_ms ({} ms)",
                                            _name, _state->timeout_ms));
    case WasmStoreState::Stop::MEMORY_LIMIT_EXCEEDED:
        return Status::MemoryLimitExceeded(_state->memory_error);
    case WasmStoreState::Stop::NONE:
        break;
    }
    return otherwise;
}

StatusOr<uint8_t*> WasmInstance::bytes(int32_t ptr, int64_t len, std::string_view what) {
    uint64_t end = static_cast<uint64_t>(static_cast<uint32_t>(ptr)) + static_cast<uint64_t>(len);
    if (len < 0 || end > wasmtime_memory_data_size(_cx, &_memory)) {
        return Status::RuntimeError(fmt::format("WebAssembly UDF {}: {} [{}, +{}) is outside its memory", _name, what,
                                                static_cast<uint32_t>(ptr), len));
    }
    return wasmtime_memory_data(_cx, &_memory) + static_cast<uint32_t>(ptr);
}

} // namespace starrocks
