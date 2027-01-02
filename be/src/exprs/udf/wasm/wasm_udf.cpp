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

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/reader.h>
#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>
#include <fmt/format.h>

#include <algorithm>
#include <cstring>

#include "base/time/time.h"
#include "base/utility/arrow_utils.h"
#include "common/runtime_profile.h"
#include "exprs/function_context.h"
#include "exprs/udf/wasm/wasm_module_service.h"
#include "exprs/udf/wasm/wasm_runtime.h"
#include "runtime/runtime_state.h"

namespace starrocks {

namespace {

// The exports of the ABI besides the memory (WasmInstance::kMemoryExport) and the UDF itself.
constexpr std::string_view kAllocExport = "sr_alloc";
constexpr std::string_view kFreeExport = "sr_free";
// A UDF error message longer than this is cut, so a broken module cannot flood the query's error.
constexpr size_t kMaxErrorMessageBytes = 4096;

// Writes `batch` to `sink` as an Arrow IPC stream of one record batch.
arrow::Status write_ipc_stream(const arrow::RecordBatch& batch, arrow::io::OutputStream* sink) {
    ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(sink, batch.schema()));
    ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(batch));
    return writer->Close();
}

// `type` with every string type replaced by the binary type of the same layout.
std::shared_ptr<arrow::DataType> strings_as_binary(const std::shared_ptr<arrow::DataType>& type) {
    auto child = [&type](int i) { return type->field(i)->WithType(strings_as_binary(type->field(i)->type())); };
    switch (type->id()) {
    case arrow::Type::STRING:
        return arrow::binary();
    case arrow::Type::LARGE_STRING:
        return arrow::large_binary();
    case arrow::Type::STRING_VIEW:
        return arrow::binary_view();
    case arrow::Type::LIST:
        return arrow::list(child(0));
    case arrow::Type::LARGE_LIST:
        return arrow::large_list(child(0));
    case arrow::Type::FIXED_SIZE_LIST:
        return arrow::fixed_size_list(child(0), static_cast<const arrow::FixedSizeListType&>(*type).list_size());
    case arrow::Type::MAP:
        return std::make_shared<arrow::MapType>(child(0), static_cast<const arrow::MapType&>(*type).keys_sorted());
    case arrow::Type::STRUCT: {
        arrow::FieldVector fields;
        for (int i = 0; i < type->num_fields(); ++i) {
            fields.push_back(child(i));
        }
        return arrow::struct_(std::move(fields));
    }
    default:
        return type;
    }
}

// `data` seen as `type`, which has its layout; shares its buffers.
std::shared_ptr<arrow::ArrayData> with_type(const std::shared_ptr<arrow::ArrayData>& data,
                                            const std::shared_ptr<arrow::DataType>& type) {
    if (type == data->type) {
        return data;
    }
    auto copy = data->Copy();
    copy->type = type;
    for (size_t i = 0; i < copy->child_data.size() && i < static_cast<size_t>(type->num_fields()); ++i) {
        copy->child_data[i] = with_type(copy->child_data[i], type->field(static_cast<int>(i))->type());
    }
    return copy;
}

// Writes `batch` as an Arrow IPC stream to the `len` bytes at `at`, which write_ipc_stream() measured for it.
Status write_ipc_stream_to(const arrow::RecordBatch& batch, uint8_t* at, int64_t len) {
    arrow::io::FixedSizeBufferWriter sink(std::make_shared<arrow::MutableBuffer>(at, len));
    RETURN_IF_ERROR(to_status(write_ipc_stream(batch, &sink)));
    auto written = sink.Tell();
    RETURN_IF_ERROR(to_status(written.status()));
    if (*written != len) {
        return Status::InternalError(fmt::format("input batch was measured as {} bytes but is {}", len, *written));
    }
    return Status::OK();
}

// Calls a UDF in an instance of its module, a batch at a time, as the ABI in wasm_udf.h says.
class WasmArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    static StatusOr<std::unique_ptr<UDFCallStub>> create(FunctionContext* ctx, std::shared_ptr<WasmModule> module,
                                                         const std::string& symbol) {
        WasmInstance::Options options;
        options.name = symbol;
        if (ctx->state() != nullptr) {
            // The fragment outlives its stubs; the stub keeps the tracker, which the instance's memory is charged to.
            options.cancelled = &ctx->state()->cancelled_ref();
            options.mem_tracker = ctx->state()->instance_mem_tracker_ptr();
        }
        ASSIGN_OR_RETURN(auto instance, WasmInstance::create(std::move(module), std::move(options)));
        ASSIGN_OR_RETURN(auto alloc_fn, instance->func(kAllocExport, 1, 1));
        ASSIGN_OR_RETURN(auto free_fn, instance->func(kFreeExport, 2, 0));
        ASSIGN_OR_RETURN(auto eval_fn, instance->func(symbol, 2, 1));
        return std::unique_ptr<UDFCallStub>(
                new WasmArrowFuncCallStub(ctx, symbol, std::move(instance), alloc_fn, free_fn, eval_fn));
    }

protected:
    StatusOr<std::shared_ptr<RecordBatch>> do_evaluate(RecordBatch&& batch) override {
        // The input is written straight into the module's memory: measured first, as sr_alloc needs its size.
        arrow::io::MockOutputStream measure;
        RETURN_IF_ERROR(to_status(write_ipc_stream(batch, &measure)));
        const int64_t input_size = measure.GetExtentBytesWritten();
        const auto in_len = static_cast<int32_t>(input_size);
        if (static_cast<int64_t>(in_len) != input_size) {
            return Status::InvalidArgument(
                    fmt::format("WebAssembly UDF {} input batch of {} bytes exceeds 2 GiB", _symbol, input_size));
        }

        // wasm_udf_call_timeout_ms is per batch.
        _instance->start_call();

        int32_t in_ptr = 0;
        RETURN_IF_ERROR(_instance->call(_alloc_fn, {in_len}, &in_ptr));
        // 0 is how sr_alloc says it has no memory for the buffer; address 0 is valid memory, which the input
        // would overwrite.
        if (in_ptr == 0) {
            return Status::MemoryLimitExceeded(
                    fmt::format("WebAssembly UDF {} cannot allocate {} bytes for its input", _symbol, in_len));
        }
        ASSIGN_OR_RETURN(uint8_t * in, _instance->bytes(in_ptr, in_len, "sr_alloc returned"));
        // The module does not run again until the UDF is called, so its memory stays where sr_alloc left it.
        if (auto st = write_ipc_stream_to(batch, in, in_len); !st.ok()) {
            (void)_instance->call(_free_fn, {in_ptr, in_len});
            return st;
        }

        int32_t ret = 0;
        RETURN_IF_ERROR(_instance->call(_eval_fn, {in_ptr, in_len}, &ret));
        ASSIGN_OR_RETURN(const uint8_t* descriptor, _instance->bytes(ret, 3 * sizeof(uint32_t), "result descriptor"));
        uint32_t desc[3];
        memcpy(desc, descriptor, sizeof(desc));
        const uint32_t status = desc[0];
        const auto out_ptr = static_cast<int32_t>(desc[1]);
        const auto out_len = static_cast<int32_t>(desc[2]);
        ASSIGN_OR_RETURN(const uint8_t* out, _instance->bytes(out_ptr, out_len, "result buffer"));

        // Read the output before sr_free runs the module again.
        std::shared_ptr<arrow::Buffer> output;
        std::string message;
        if (status == 0) {
            auto allocated = arrow::AllocateBuffer(out_len);
            RETURN_IF_ERROR(to_status(allocated.status()));
            output = std::move(allocated).ValueUnsafe();
            memcpy(output->mutable_data(), out, out_len);
        } else {
            message.assign(reinterpret_cast<const char*>(out), std::min<size_t>(out_len, kMaxErrorMessageBytes));
        }
        RETURN_IF_ERROR(_instance->call(_free_fn, {in_ptr, in_len}));
        RETURN_IF_ERROR(_instance->call(_free_fn, {out_ptr, out_len}));

        if (status != 0) {
            return Status::RuntimeError(fmt::format("WebAssembly UDF {} failed: {}", _symbol, message));
        }
        return _deserialize(std::move(output), batch.num_rows());
    }

private:
    WasmArrowFuncCallStub(FunctionContext* ctx, std::string symbol, std::unique_ptr<WasmInstance> instance,
                          wasmtime_func_t alloc_fn, wasmtime_func_t free_fn, wasmtime_func_t eval_fn)
            : AbstractArrowFuncCallStub(ctx),
              _symbol(std::move(symbol)),
              _instance(std::move(instance)),
              _alloc_fn(alloc_fn),
              _free_fn(free_fn),
              _eval_fn(eval_fn) {}

    StatusOr<std::shared_ptr<RecordBatch>> _deserialize(std::shared_ptr<arrow::Buffer> output, int64_t num_rows) {
        auto reader = arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(output));
        if (!reader.ok()) {
            return Status::RuntimeError(fmt::format("WebAssembly UDF {} returned an invalid Arrow IPC stream: {}",
                                                    _symbol, reader.status().ToString()));
        }
        std::shared_ptr<RecordBatch> result;
        auto st = (*reader)->ReadNext(&result);
        if (!st.ok()) {
            return Status::RuntimeError(
                    fmt::format("WebAssembly UDF {} returned an invalid Arrow IPC stream: {}", _symbol, st.ToString()));
        }
        if (result == nullptr || result->num_columns() != 1 || result->num_rows() != num_rows) {
            return Status::RuntimeError(fmt::format(
                    "WebAssembly UDF {} must return one record batch of one column and {} rows, got {} columns and "
                    "{} rows",
                    _symbol, num_rows, result == nullptr ? 0 : result->num_columns(),
                    result == nullptr ? 0 : result->num_rows()));
        }
        // Reading a stream checks its framing, not its arrays; the conversion to columns trusts their offsets
        // and lengths, which a faulty module could have pointed out of their buffers. Strings are checked as
        // bytes: like the other UDFs, a UDF may return a VARCHAR that is not UTF-8.
        const auto& column = result->column_data(0);
        if (auto valid = arrow::MakeArray(with_type(column, strings_as_binary(column->type)))->ValidateFull();
            !valid.ok()) {
            return Status::RuntimeError(
                    fmt::format("WebAssembly UDF {} returned invalid Arrow data: {}", _symbol, valid.ToString()));
        }
        return result;
    }

    const std::string _symbol;
    const std::unique_ptr<WasmInstance> _instance;
    const wasmtime_func_t _alloc_fn;
    const wasmtime_func_t _free_fn;
    const wasmtime_func_t _eval_fn;
};

} // namespace

bool wasm_udf_supported() {
    return true;
}

Status check_wasm_udf_module(const WasmModule& module, const std::string& path) {
    if (!module.exports(WasmInstance::kMemoryExport, WASM_EXTERN_MEMORY) ||
        !module.exports(kAllocExport, WASM_EXTERN_FUNC) || !module.exports(kFreeExport, WASM_EXTERN_FUNC)) {
        return Status::InvalidArgument(
                fmt::format("WebAssembly UDF module {} must export a memory '{}' and functions '{}' and '{}'", path,
                            WasmInstance::kMemoryExport, kAllocExport, kFreeExport));
    }
    return Status::OK();
}

StatusOr<std::shared_ptr<WasmModule>> compile_wasm_udf_module(const std::string& path) {
    ASSIGN_OR_RETURN(auto module, WasmModule::compile(path));
    RETURN_IF_ERROR(check_wasm_udf_module(*module, path));
    return module;
}

std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmModule> module,
                                                   const std::string& symbol) {
    auto stub = WasmArrowFuncCallStub::create(ctx, std::move(module), symbol);
    if (!stub.ok()) {
        return create_error_call_stub(stub.status());
    }
    return std::move(stub).value();
}

StatusOr<std::shared_ptr<WasmUdfFunction>> WasmUdfFunction::open(RuntimeState* state, const std::string& path,
                                                                 std::string symbol) {
    ASSIGN_OR_RETURN(auto module, acquire_wasm_udf_module(path));
    if (module->is_ready()) {
        // Loaded by an earlier query, or failed to load a moment ago, which fails this query now.
        RETURN_IF_ERROR(module->module().status());
    } else {
        state->async_preconditions().add(module);
    }
    return std::make_shared<WasmUdfFunction>(std::move(module), std::move(symbol));
}

WasmUdfFunction::WasmUdfFunction(std::shared_ptr<WasmModuleHandle> module, std::string symbol)
        : _module(std::move(module)), _symbol(std::move(symbol)) {}

std::unique_ptr<UDFCallStub> WasmUdfFunction::create_stub(FunctionContext* ctx, RuntimeState* state) {
    auto module = _wait(state);
    if (!module.ok()) {
        return create_error_call_stub(module.status());
    }
    std::call_once(_reported, [&] {
        state->runtime_profile()->add_info_string(fmt::format("WasmUdfModule({})", _symbol), _module->origin());
    });
    return create_wasm_call_stub(ctx, std::move(module).value(), _symbol);
}

StatusOr<std::shared_ptr<WasmModule>> WasmUdfFunction::_wait(RuntimeState* state) {
    if (_module->is_ready()) {
        return _module->module();
    }
    const int64_t timeout_ms = int64_t{state->query_options().query_timeout} * 1000;
    const int64_t start_ms = MonotonicMillis();
    constexpr int64_t kCancelCheckMs = 100;
    while (true) {
        auto result = _module->wait(kCancelCheckMs);
        if (_module->is_ready()) {
            return result;
        }
        if (int64_t waited_ms = MonotonicMillis() - start_ms; waited_ms >= timeout_ms) {
            return Status::TimedOut(
                    fmt::format("WebAssembly UDF module {} is still loading after {} ms", _module->name(), waited_ms));
        }
        if (state->is_cancelled()) {
            return Status::Cancelled("query cancelled while its WebAssembly UDF module was loading");
        }
    }
}

} // namespace starrocks
