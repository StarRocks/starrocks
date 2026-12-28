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

#include "exprs/table_function/java_udtf_function.h"

#include <memory>
#include <utility>

#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/compiler_util.h"
#include "exprs/function_context.h"
#include "exprs/table_function/table_function.h"
#include "exprs/udf/java/arrow_udf_jni.h"
#include "exprs/udf/java/java_data_converter.h"
#include "exprs/udf/java/java_udf.h"
#include "exprs/udf/java/java_udf_reflection.h"
#include "exprs/udf/udf_strict.h"
#include "gutil/casts.h"
#include "jni.h"
#include "platform/user_function_cache.h"
#include "runtime/java/java_env.h"
#include "runtime/java/java_runtime.h"
#include "runtime/runtime_state.h"
#include "types/type_descriptor.h"

namespace starrocks {
const TableFunction* getJavaUDTFFunction() {
    static JavaUDTFFunction java_table_function;
    return &java_table_function;
}

class JavaUDTFState : public TableFunctionState {
public:
    JavaUDTFState(std::string libpath, std::string symbol, std::vector<TypeDescriptor> type_desc, const TTypeDesc& desc,
                  std::string name, bool strict)
            : _libpath(std::move(libpath)),
              _symbol(std::move(symbol)),
              _arg_type_descs(std::move(type_desc)),
              _ret_type(TypeDescriptor::from_thrift(desc)),
              _name(std::move(name)),
              _strict(strict) {}

    ~JavaUDTFState() override = default;

    Status open();
    void close();

    const TypeDescriptor& type_desc() { return _ret_type; }
    JavaUdfMethodDescriptor* method_process() { return _process.get(); }
    const std::vector<TypeDescriptor>& arg_type_descs() const { return _arg_type_descs; }
    jclass get_udtf_clazz() { return _udtf_class.clazz(); }
    jobject handle() { return _udtf_handle.handle(); }

    // Per-SQL-arg / return UdfTypeDesc Java handles. Slots whose type subtree contains
    // no STRUCT are stored as null-handle and the existing scalar/array/map paths run
    // unchanged. The handles are owned by `_process_type_descs` (global refs).
    jobject arg_type_desc_handle(int i) const {
        if (i < 0 || i >= static_cast<int>(_process_type_descs.args.size())) {
            return nullptr;
        }
        return _process_type_descs.args[i].handle();
    }
    jobject return_type_desc_handle() const { return _process_type_descs.ret.handle(); }

    // How process() takes NULL arguments; set in open().
    const UdfNullPolicy& null_policy() const { return _null_policy; }

private:
    std::string _libpath;
    std::string _symbol;

    std::unique_ptr<JavaUdfClassLoader> _class_loader;
    std::unique_ptr<JavaUdfClassAnalyzer> _analyzer;
    JVMClass _udtf_class = nullptr;
    JavaGlobalRef _udtf_handle = nullptr;
    std::unique_ptr<JavaUdfMethodDescriptor> _process;
    std::vector<TypeDescriptor> _arg_type_descs;
    TypeDescriptor _ret_type;
    JavaUdfMethodTypeDescs _process_type_descs;
    std::string _name;
    bool _strict;
    UdfNullPolicy _null_policy;
};

Status JavaUDTFState::open() {
    RETURN_IF_ERROR(detect_java_runtime());
    _class_loader = std::make_unique<JavaUdfClassLoader>(std::move(_libpath));
    RETURN_IF_ERROR(_class_loader->init());
    _analyzer = std::make_unique<JavaUdfClassAnalyzer>();

    ASSIGN_OR_RETURN(_udtf_class, _class_loader->getClass(_symbol));
    ASSIGN_OR_RETURN(_udtf_handle, _udtf_class.newInstance());

    auto* analyzer = _analyzer.get();
    auto add_method = [&](const std::string& name, jclass clazz, std::unique_ptr<JavaUdfMethodDescriptor>* res) {
        std::string method_name = name;
        std::string signature;
        std::vector<JavaUdfMethodTypeDescriptor> mtdesc;
        RETURN_IF_ERROR(analyzer->get_signature(clazz, method_name, &signature));
        RETURN_IF_ERROR(analyzer->get_udaf_method_desc(signature, &mtdesc));
        *res = std::make_unique<JavaUdfMethodDescriptor>();
        (*res)->name = std::move(method_name);
        (*res)->signature = std::move(signature);
        (*res)->method_desc = std::move(mtdesc);
        // The reflective Method object is needed for STRUCT-aware UdfTypeDesc construction
        // (walks getGenericParameterTypes / getGenericReturnType). For non-STRUCT signatures
        // it's unused but harmless.
        ASSIGN_OR_RETURN((*res)->method, analyzer->get_method_object(clazz, name));
        return Status::OK();
    };
    RETURN_IF_ERROR(add_method("process", _udtf_class.clazz(), &_process));
    _null_policy = UdfNullPolicy(_strict, "Java UDTF " + _name, "process", _process->primitive_arguments(1));

    // Build per-SQL-arg / return UdfTypeDesc trees for the `process` method when STRUCT
    // appears anywhere in the signature. The same UdfTypeDesc is consulted by both
    // cast_to_jvalue (per-row input boxing) and append_jvalue / check_type_matched
    // (per-row output drain).
    //
    // UDTF's Java method returns `T[]` (an array of rows) but the SQL return type is the
    // per-row element type, so pass `unwrap_return_array_layer=true` to drop the array
    // layer off the reflective formal type before pairing it with `_ret_type`.
    {
        JNIEnv* env = JVMHelper::getInstance().getEnv();
        ASSIGN_OR_RETURN(_process_type_descs,
                         build_method_udf_type_descs(env, _process->method.handle(), _arg_type_descs, _ret_type,
                                                     /*state_offset=*/0, /*unwrap_return_array_layer=*/true));
    }

    return Status::OK();
}

Status JavaUDTFFunction::init(const TFunction& fn, TableFunctionState** state) const {
    std::string libpath;
    auto instance = UserFunctionCache::instance();
    RETURN_IF_ERROR(instance->get_libpath(fn.fid, fn.hdfs_location, fn.checksum, TFunctionBinaryType::SRJAR, &libpath,
                                          fn.cloud_configuration));
    // Now we only support one return types
    std::vector<TypeDescriptor> arg_typedescs;
    arg_typedescs.reserve(fn.arg_types.size());
    for (auto& type : fn.arg_types) {
        arg_typedescs.push_back(TypeDescriptor::from_thrift(type));
    }
    *state = new JavaUDTFState(std::move(libpath), fn.table_fn.symbol, arg_typedescs, fn.table_fn.ret_types[0],
                               fn.name.function_name, fn.__isset.strict && fn.strict);
    return Status::OK();
}

Status JavaUDTFFunction::prepare(TableFunctionState* state) const {
    // Nothing to do
    return Status::OK();
}

Status JavaUDTFFunction::open(RuntimeState* runtime_state, TableFunctionState* state) const {
    auto open_status = [state]() {
        RETURN_IF_ERROR(down_cast<JavaUDTFState*>(state)->open());
        return Status::OK();
    };
    auto promise = JavaEnv::GetInstance()->submit_java_udf_call(runtime_state, open_status);
    RETURN_IF_ERROR(promise->get_future().get());
    return Status::OK();
}

Status JavaUDTFFunction::close(RuntimeState* runtime_state, TableFunctionState* state) const {
    auto promise = JavaEnv::GetInstance()->submit_java_udf_call(runtime_state, [state]() {
        delete state;
        return Status::OK();
    });
    RETURN_IF_ERROR(promise->get_future().get());
    return Status::OK();
}

// Drain the per-input-row output arrays (rets[i] = T[] for input row i) into the output column and
// build the row-expansion offsets. Shared by the per-row (boxed) and vectorized (arrow) UDTF paths,
// which differ only in how they produce `rets`.
static std::pair<Columns, UInt32Column::Ptr> emit_udtf_rows(JNIEnv* env, RuntimeState* runtime_state,
                                                            JavaUDTFState* stateUDTF, const std::vector<jobject>& rets,
                                                            size_t num_rows) {
    Columns res;
    auto offsets_col = UInt32Column::create();
    auto& offsets = offsets_col->get_data();
    offsets.resize(num_rows + 1);

    auto col = ColumnHelper::create_column(stateUDTF->type_desc(), true);
    col->reserve(num_rows);

    for (int i = 0; i < num_rows; ++i) {
        int len = rets[i] != nullptr ? env->GetArrayLength((jarray)rets[i]) : 0;
        offsets[i + 1] = offsets[i] + len;
        for (int j = 0; j < len; ++j) {
            jobject vi = env->GetObjectArrayElement((jobjectArray)rets[i], j);
            LOCAL_REF_GUARD_ENV(env, vi);
            auto st = check_type_matched(stateUDTF->type_desc(), vi, stateUDTF->return_type_desc_handle());
            if (UNLIKELY(!st.ok())) {
                stateUDTF->set_status(st);
                return {};
            }
            auto ares = append_jvalue(stateUDTF->type_desc(), true, col.get(), {.l = vi},
                                      runtime_state != nullptr && runtime_state->error_if_overflow(),
                                      stateUDTF->return_type_desc_handle());
            if (UNLIKELY(!ares.ok())) {
                stateUDTF->set_status(Status::InternalError(ares.to_string()));
                return {};
            }
        }
    }

    res.emplace_back(std::move(col));

    if (auto jthr = env->ExceptionOccurred(); jthr != nullptr) {
        std::string err = fmt::format("execute UDF Function meet Exception:{}",
                                      JVMHelper::getInstance().dumpExceptionString(jthr));
        LOG(WARNING) << err;
        env->ExceptionClear();
    }
    return std::make_pair(std::move(res), std::move(offsets_col));
}

std::pair<Columns, UInt32Column::Ptr> JavaUDTFFunction::process(RuntimeState* runtime_state,
                                                                TableFunctionState* state) const {
    const Columns& cols = state->get_columns();
    auto* stateUDTF = down_cast<JavaUDTFState*>(state);

    JNIEnv* env = JVMHelper::getInstance().getEnv();

    std::vector<jvalue> call_stack;
    std::vector<jobject> rets;
    size_t num_rows = cols[0]->size();
    size_t num_cols = cols.size();
    state->set_processed_rows(num_rows);

    call_stack.reserve(num_cols);
    rets.resize(num_rows);

    // reserve 16 local refs
    DeferOp defer = DeferOp([&]() {
        // clean up arrays
        env->PopLocalFrame(nullptr);
    });
    env->PushLocalFrame(num_cols * num_rows + 16);

    jmethodID methodID = env->GetMethodID(stateUDTF->get_udtf_clazz(), stateUDTF->method_process()->name.c_str(),
                                          stateUDTF->method_process()->signature.c_str());

    // Boundary check: method_desc must have at least num_cols + 1 elements
    // (index 0 is return type, indices 1..num_cols are parameter types)
    if (stateUDTF->method_process()->method_desc.size() < num_cols + 1) {
        state->set_status(
                Status::InternalError(fmt::format("method_desc size mismatch: need at least {}, got {}", num_cols + 1,
                                                  stateUDTF->method_process()->method_desc.size())));
        return {};
    }

    auto rows = stateUDTF->null_policy().select_rows(cols, num_rows);
    if (!rows.ok()) {
        state->set_status(rows.status());
        return {};
    }

    for (int i = 0; i < num_rows; ++i) {
        if (!rows->contains(i)) {
            // A row that process() does not get produces no rows.
            rets[i] = nullptr;
            continue;
        }
        DeferOp defer = DeferOp([&]() {
            for (int j = 0; j < num_cols; ++j) {
                release_jvalue(stateUDTF->method_process()->method_desc[j + 1].is_box, call_stack[j]);
            }
            call_stack.clear();
        });

        for (int j = 0; j < num_cols; ++j) {
            auto method_type = stateUDTF->method_process()->method_desc[j + 1];
            auto val_st = cast_to_jvalue(stateUDTF->arg_type_descs()[j], method_type.is_box, cols[j].get(), i,
                                         stateUDTF->arg_type_desc_handle(j));
            if (!val_st.ok()) {
                stateUDTF->set_status(val_st.status());
                return {};
            }
            call_stack.push_back(val_st.value());
        }

        rets[i] = env->CallObjectMethodA(stateUDTF->handle(), methodID, call_stack.data());

        if (auto jthr = env->ExceptionOccurred(); jthr != nullptr) {
            std::string err = fmt::format("execute UDF Function meet Exception:{}",
                                          JVMHelper::getInstance().dumpExceptionString(jthr));
            LOG(WARNING) << err;
            env->ExceptionClear();
            state->set_status(Status::InternalError(err));
            return std::make_pair(Columns{}, nullptr);
        }
    }

    return emit_udtf_rows(env, runtime_state, stateUDTF, rets, num_rows);
}

// Vectorized ("input"="arrow") Java UDTF. Isolates the arrow calling convention from the per-row
// JavaUDTFFunction: it reuses init/open/close (class + process-method loading) and overrides only
// process(), invoking process(FieldVector...) once per batch over the Arrow C Data Interface. The
// output stays boxed (T[][]), so the row-expansion drain (emit_udtf_rows) is shared.
class ArrowJavaUDTFFunction final : public JavaUDTFFunction {
public:
    std::pair<Columns, UInt32Column::Ptr> process(RuntimeState* runtime_state,
                                                  TableFunctionState* state) const override {
        const Columns& cols = state->get_columns();
        auto* stateUDTF = down_cast<JavaUDTFState*>(state);
        JNIEnv* env = JVMHelper::getInstance().getEnv();

        size_t num_rows = cols[0]->size();
        std::vector<jobject> rets;
        rets.resize(num_rows);
        state->set_processed_rows(num_rows);

        DeferOp defer = DeferOp([&]() { env->PopLocalFrame(nullptr); });
        env->PushLocalFrame(static_cast<int>(num_rows) + 16);

        // The rows that process() does not get produce no rows.
        auto rows = stateUDTF->null_policy().select_rows(cols, num_rows);
        if (!rows.ok()) {
            state->set_status(rows.status());
            return {};
        }
        if (rows->size() == 0) {
            return emit_udtf_rows(env, runtime_state, stateUDTF, rets, num_rows);
        }
        Columns args = select_udf_arguments(*rows, cols);

        ExportedArrowBatch input;
        Status st = input.export_columns(rows->size(), args, stateUDTF->arg_type_descs().data());
        if (!st.ok()) {
            state->set_status(st);
            return {};
        }
        auto helper_cls = arrow_udf_helper_class();
        if (!helper_cls.ok()) {
            state->set_status(helper_cls.status());
            return {};
        }
        jmethodID mid = env->GetStaticMethodID(helper_cls.value(), "evaluateUDTF",
                                               "(Ljava/lang/Object;Ljava/lang/reflect/Method;JJ)[[Ljava/lang/Object;");
        auto result = (jobjectArray)env->CallStaticObjectMethod(helper_cls.value(), mid, stateUDTF->handle(),
                                                                stateUDTF->method_process()->method.handle(),
                                                                input.schema_addr(), input.array_addr());
        if (auto jthr = env->ExceptionOccurred(); jthr != nullptr) {
            std::string err = fmt::format("execute arrow UDTF meet Exception:{}",
                                          JVMHelper::getInstance().dumpExceptionString(jthr));
            LOG(WARNING) << err;
            env->ExceptionClear();
            state->set_status(Status::InternalError(err));
            return {};
        }
        int result_len = result != nullptr ? env->GetArrayLength(result) : 0;
        if (result_len != static_cast<int>(rows->size())) {
            state->set_status(Status::InternalError(
                    fmt::format("arrow UDTF process() returned {} rows, expected {}", result_len, rows->size())));
            return {};
        }
        for (int i = 0, from = 0; i < num_rows; ++i) {
            rets[i] = rows->contains(i) ? env->GetObjectArrayElement(result, from++) : nullptr;
        }
        return emit_udtf_rows(env, runtime_state, stateUDTF, rets, num_rows);
    }
};

const TableFunction* getArrowJavaUDTFFunction() {
    static ArrowJavaUDTFFunction arrow_java_table_function;
    return &arrow_java_table_function;
}
} // namespace starrocks
