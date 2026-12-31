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

#include "exprs/arrow_function_call.h"

#include <memory>

#include "base/format.h"
#include "column/chunk.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/vectorized_fwd.h"
#include "exprs/expr_context.h"
#include "exprs/function_context.h"
#include "exprs/udf/java/jni_arrow_func_call_stub.h"
#include "exprs/udf/python/callstub.h"
#include "exprs/udf/wasm/wasm_udf.h"
#include "gen_cpp/Types_types.h"
#include "platform/user_function_cache.h"
#include "runtime/current_thread.h"
#include "runtime/java/java_runtime.h"

namespace starrocks {

struct ArrowCallStubCtx {
    DriverUDFCallStubPools stubs;
    std::shared_ptr<WasmUdfFunction> wasm;
};

ArrowFunctionCallExpr::ArrowFunctionCallExpr(const TExprNode& node)
        : Expr(node), _null_policy(_fn.__isset.strict && _fn.strict) {}

StatusOr<ColumnPtr> ArrowFunctionCallExpr::evaluate_checked(ExprContext* context, Chunk* chunk) {
    Columns columns(children().size());
    size_t num_rows = chunk != nullptr ? chunk->num_rows() : 1;
    for (int i = 0; i < _children.size(); ++i) {
        ASSIGN_OR_RETURN(columns[i], _children[i]->evaluate_checked(context, chunk));
        columns[i] = ColumnHelper::unfold_const_column(_children[i]->type(), num_rows, columns[i]);
    }

    FunctionContext* function_context = context->fn_context(_fn_context_index);
    const int32_t driver_id = CurrentThread::current().get_driver_id();
    auto call = [&](const Columns& args, size_t rows) {
        return _call_stub_ctx->stubs.evaluate(
                driver_id, [&](int32_t id) { return _build_stub(id, function_context); }, args, rows);
    };
    ASSIGN_OR_RETURN(auto rows, _null_policy.select_rows(columns, num_rows));
    return call_scalar_udf(rows, _type, columns, call);
}

Status ArrowFunctionCallExpr::prepare(RuntimeState* state, ExprContext* context) {
    _runtime_state = state;
    // init Expr::prepare
    RETURN_IF_ERROR(Expr::prepare(state, context));
    DCHECK(_fn.__isset.fid);

    FunctionContext::TypeDesc return_type = _type;
    std::vector<FunctionContext::TypeDesc> args_types;

    args_types.reserve(_children.size());
    for (Expr* child : _children) {
        args_types.push_back(child->type());
    }

    _fn_context_index = context->register_func(state, return_type, args_types);
    context->fn_context(_fn_context_index)->set_is_udf(true);

    return Status::OK();
}

Status ArrowFunctionCallExpr::open(RuntimeState* state, ExprContext* context,
                                   FunctionContext::FunctionStateScope scope) {
    RETURN_IF_ERROR(Expr::open(state, context, scope));
    // Arrow-input Java UDFs run their evaluate() in the JVM; make sure the JVM is up.
    if (_fn.binary_type == TFunctionBinaryType::SRJAR) {
        RETURN_IF_ERROR(detect_java_runtime());
    }
    FunctionContext* fn_ctx = context->fn_context(_fn_context_index);
    Columns const_columns;
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        const_columns.reserve(_children.size());
        for (const auto& child : _children) {
            ASSIGN_OR_RETURN(auto&& child_col, child->evaluate_const(context))
            const_columns.emplace_back(std::move(child_col));
        }
        fn_ctx->set_constant_columns(std::move(const_columns));
    }
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto function_cache = UserFunctionCache::instance();
        UserFunctionCache::FunctionCacheDesc desc(_fn.fid, _fn.hdfs_location, _fn.checksum, _fn.binary_type,
                                                  _fn.cloud_configuration);
        if (_fn.binary_type == TFunctionBinaryType::WASM) {
            // Downloaded like any other UDF; its module is compiled in the background.
            RETURN_IF_ERROR(function_cache->get_libpath(desc, &_lib_path));
            _call_stub_ctx = std::make_shared<ArrowCallStubCtx>();
            ASSIGN_OR_RETURN(_call_stub_ctx->wasm, WasmUdfFunction::open(state, _lib_path, _fn.scalar_fn.symbol));
            return Status::OK();
        }
        if (_fn.hdfs_location != "inline") {
            if (_fn.binary_type == TFunctionBinaryType::PYTHON && !_fn.service_url.empty()) {
                // External-worker mode: don't download the zip on the BE (the remote worker can't
                // see BE-local paths). Hand the original location (e.g. an http(s) URL) to the
                // worker, which downloads and zipimports it itself.
                _lib_path = _fn.hdfs_location;
            } else {
                RETURN_IF_ERROR(function_cache->get_libpath(desc, &_lib_path));
            }
        } else {
            _lib_path = "inline";
        }
        _call_stub_ctx = std::make_shared<ArrowCallStubCtx>();
    }
    return Status::OK();
}

void ArrowFunctionCallExpr::close(RuntimeState* state, ExprContext* context,
                                  FunctionContext::FunctionStateScope scope) {
    Expr::close(state, context, scope);
}

bool ArrowFunctionCallExpr::is_constant() const {
    return false;
}

std::unique_ptr<UDFCallStub> ArrowFunctionCallExpr::_build_stub(int32_t driver_id, FunctionContext* context) {
    auto binary_type = _fn.binary_type;
    if (binary_type == TFunctionBinaryType::SRJAR) {
        return create_jni_arrow_call_stub(context, _runtime_state, _lib_path, _fn.scalar_fn.symbol);
    }
    if (binary_type == TFunctionBinaryType::PYTHON) {
        PyFunctionDescriptor py_func_desc;
        py_func_desc.symbol = _fn.scalar_fn.symbol;
        py_func_desc.location = _lib_path;
        py_func_desc.input_type = _fn.input_type;
        py_func_desc.input_types = context->get_arg_types();
        py_func_desc.return_type = context->get_return_type();
        py_func_desc.content = _fn.content;
        py_func_desc.service_url = _fn.service_url;
        py_func_desc.checksum = _fn.checksum;
        py_func_desc.driver_id = driver_id;
        return build_py_call_stub(context, py_func_desc);
    }
    if (binary_type == TFunctionBinaryType::WASM) {
        return _call_stub_ctx->wasm->create_stub(context, _runtime_state);
    }
#ifndef __APPLE__
    return create_error_call_stub(Status::NotFound(fmt::format("unsupported function type:{}", binary_type)));
#else
    return nullptr;
#endif
}

} // namespace starrocks
