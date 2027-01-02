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

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/statusor.h"
#include "exprs/function_context.h"
#include "exprs/udf/udf_strict.h"
#include "jni.h"
#include "runtime/java/java_global_ref.h"
#include "runtime/java/jvm_class.h"

namespace starrocks {

class DirectByteBuffer;
class JavaUdfClassLoader;
class JavaUdfClassAnalyzer;
class UDAFFunction;
struct JavaUdfMethodDescriptor;

struct JavaUDAFState {
    JavaUDAFState(int handle_) : handle(handle_) {}
    ~JavaUDAFState() = default;
    // UDAF State
    int handle;
};

class AggBatchCallStub {
public:
    static inline const char* stub_clazz_name = "com.starrocks.udf.gen.CallStub";
    static inline const char* batch_update_method_name = "batchCallV";

    AggBatchCallStub(FunctionContext* ctx, jobject caller, JVMClass&& clazz, JavaGlobalRef&& method)
            : _ctx(ctx), _caller(caller), _stub_clazz(std::move(clazz)), _stub_method(std::move(method)) {}

    FunctionContext* ctx() { return _ctx; }

    void batch_update_single(int num_rows, jobject state, jobject* input, int cols);

private:
    FunctionContext* _ctx;
    // UDAF object handle, owned by JavaUDAFUniqueContext
    jobject _caller;
    JVMClass _stub_clazz;
    JavaGlobalRef _stub_method;
};

class BatchEvaluateStub {
public:
    static inline const char* stub_clazz_name = "com.starrocks.udf.gen.CallStub";
    static inline const char* batch_evaluate_method_name = "batchCallV";

    BatchEvaluateStub(jobject caller, JVMClass&& clazz, JavaGlobalRef&& method)
            : _caller(caller), _stub_clazz(std::move(clazz)), _stub_method(std::move(method)) {}

    StatusOr<jobject> batch_evaluate(int num_rows, jobject* input, int cols);

private:
    jobject _caller;
    JVMClass _stub_clazz;
    JavaGlobalRef _stub_method;
};

// UDAF State Lists
// mapping a java object as a int index
// use get method to
// TODO: implement a Java binder to avoid using this class
class UDAFStateList {
public:
    static inline const char* clazz_name = "com.starrocks.udf.FunctionStates";
    UDAFStateList(JavaGlobalRef&& handle, JavaGlobalRef&& get, JavaGlobalRef&& batch_get, JavaGlobalRef&& add,
                  JavaGlobalRef&& remove, JavaGlobalRef&& clear);

    jobject handle() { return _handle.handle(); }

    // get state with index state
    jobject get_state(FunctionContext* ctx, JNIEnv* env, int state);

    // batch get states
    jobject get_state(FunctionContext* ctx, JNIEnv* env, jobject state_ids);

    // add a state to StateList
    int add_state(FunctionContext* ctx, JNIEnv* env, jobject state);

    // remove a state from StateList
    void remove(FunctionContext* ctx, JNIEnv* env, int state);

    // clear all state in StateList
    void clear(FunctionContext* ctx, JNIEnv* env);

private:
    JavaGlobalRef _handle;
    JavaGlobalRef _get_method;
    JavaGlobalRef _batch_get_method;
    JavaGlobalRef _add_method;
    JavaGlobalRef _remove_method;
    JavaGlobalRef _clear_method;
    jmethodID _get_method_id;
    jmethodID _batch_get_method_id;
    jmethodID _add_method_id;
    jmethodID _remove_method_id;
    jmethodID _clear_method_id;
};

struct JavaUDFContext {
    JavaUDFContext() = default;
    ~JavaUDFContext();

    std::unique_ptr<JavaUdfClassLoader> udf_classloader;
    std::unique_ptr<JavaUdfClassAnalyzer> analyzer;
    std::unique_ptr<BatchEvaluateStub> call_stub;

    JVMClass udf_class = nullptr;
    JavaGlobalRef udf_handle = nullptr;

    // Java Method
    std::unique_ptr<JavaUdfMethodDescriptor> prepare;
    std::unique_ptr<JavaUdfMethodDescriptor> evaluate;
    std::unique_ptr<JavaUdfMethodDescriptor> close;

    // Per-argument and return-type UdfTypeDesc Java objects mirroring the SQL
    // TypeDescriptor of each slot, with the formal Java record class captured at
    // every STRUCT slot. Built once at UDF context construction (walking
    // Method.getGenericParameterTypes() / getGenericReturnType() in lockstep with
    // the SQL type tree). Passed verbatim to the unified UDFHelper.writeResult and
    // input-boxing entry points so the recursion lives entirely on the Java side.
    std::vector<JavaGlobalRef> evaluate_arg_type_descs;
    JavaGlobalRef evaluate_return_type_desc = nullptr;
    // Per-arg flag: the parameter of evaluate is a java.nio.ByteBuffer. Empty if there is none.
    std::vector<bool> evaluate_byte_buffer_args;
};

// Shareable, cacheable UDAF class-level context.
// Contains class references and method descriptors - no per-aggregation state.
// Cached via UserFunctionCache::load_cacheable_java_udf.
struct JavaUDAFSharedContext {
    ~JavaUDAFSharedContext();

    std::unique_ptr<JavaUdfClassLoader> udf_classloader;

    JVMClass udaf_class = nullptr;
    JVMClass udaf_state_class = nullptr;

    std::unique_ptr<JavaUdfMethodDescriptor> create;
    std::unique_ptr<JavaUdfMethodDescriptor> destory;
    std::unique_ptr<JavaUdfMethodDescriptor> update;
    std::unique_ptr<JavaUdfMethodDescriptor> merge;
    std::unique_ptr<JavaUdfMethodDescriptor> finalize;
    std::unique_ptr<JavaUdfMethodDescriptor> serialize;
    std::unique_ptr<JavaUdfMethodDescriptor> serialize_size;

    // Window function methods (optional)
    std::unique_ptr<JavaUdfMethodDescriptor> reset;
    std::unique_ptr<JavaUdfMethodDescriptor> window_update;
    std::unique_ptr<JavaUdfMethodDescriptor> get_values;

    // Generated stub class/method - used to create a per-aggregator AggBatchCallStub
    JVMClass update_stub_clazz = nullptr;
    JavaGlobalRef update_stub_method = nullptr;

    // FunctionStates method objects - looked up once, cloned per aggregator instance
    JavaGlobalRef states_get_method = nullptr;
    JavaGlobalRef states_batch_get_method = nullptr;
    JavaGlobalRef states_add_method = nullptr;
    JavaGlobalRef states_remove_method = nullptr;
    JavaGlobalRef states_clear_method = nullptr;

    // Per-argument UdfTypeDesc Java objects mirroring the SQL TypeDescriptor of each
    // UDAF arg (read by `update`). Slots whose type subtree contains no STRUCT are
    // null-handle. Built once at shared-context construction by walking
    // update.getGenericParameterTypes() (with state_offset=1 for the leading State arg).
    std::vector<JavaGlobalRef> update_arg_type_descs;
    // UdfTypeDesc for `finalize`'s return type when the subtree contains a STRUCT;
    // null-handle otherwise. Used by the UDAF finalize / batch_finalize paths to
    // route through the unified UDFHelper.writeResult drain.
    JavaGlobalRef finalize_return_type_desc = nullptr;
};

// Per-aggregator UDAF context stored as FunctionContext::FRAGMENT_LOCAL.
// Holds a reference to the shared class-level JavaUDAFSharedContext plus
// mutable per-aggregation state.
struct JavaUDAFUniqueContext;

class UDAFFunction {
public:
    UDAFFunction(jobject udaf_handle, FunctionContext* function_ctx, JavaUDAFUniqueContext* ctx)
            : _udaf_handle(udaf_handle), _function_context(function_ctx), _ctx(ctx) {}
    // create a new state for UDAF
    int create();
    // destroy state
    void destroy(int state);
    // UDAF Update Function
    void update(jvalue* val);
    // UDAF merge
    void merge(int state, jobject buffer);
    void serialize(int state, jobject buffer);
    // UDAF State serialize_size
    int serialize_size(int state);
    // UDAF finalize
    jvalue finalize(int state);

    // WindowFunction reset
    void reset(int state);

    // WindowFunction updateBatch
    jobject window_update_batch(int state, int peer_group_start, int peer_group_end, int frame_start, int frame_end,
                                int col_sz, jobject* cols);

private:
    jobject _convert_to_jobject(int state);

    // not owned udaf function handle
    jobject _udaf_handle;
    FunctionContext* _function_context;
    JavaUDAFUniqueContext* _ctx;
};

struct JavaUDAFUniqueContext {
    ~JavaUDAFUniqueContext();

    // Shared, possibly cached class-level context
    std::shared_ptr<JavaUDAFSharedContext> ctx;

    // Per-aggregator UDAF object instance and its batch-update stub
    JavaGlobalRef handle = nullptr;
    std::unique_ptr<AggBatchCallStub> update_batch_call_stub;

    // Per-aggregator mutable state
    std::unique_ptr<UDAFStateList> states;
    std::unique_ptr<UDAFFunction> _func;
    std::unique_ptr<DirectByteBuffer> buffer;
    std::vector<uint8_t> buffer_data;

    // How update() takes NULL arguments.
    UdfNullPolicy null_policy;
};

// Java UDAF lifecycle management based on FunctionContext::FRAGMENT_LOCAL state.
JavaUDAFUniqueContext* get_java_udaf_context(FunctionContext* ctx);
void attach_java_udaf_context(FunctionContext* ctx, std::unique_ptr<JavaUDAFUniqueContext> udaf_ctx);
void clear_java_udaf_states(FunctionContext* ctx);
void destroy_java_udaf_context(FunctionContext* ctx);

} // namespace starrocks
