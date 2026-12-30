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

#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <vector>

#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "exprs/agg/aggregate.h"
#include "exprs/function_context.h"
#include "exprs/udf/java/arrow_udf_jni.h"
#include "exprs/udf/java/java_data_converter.h"
#include "exprs/udf/java/java_udf.h"
#include "exprs/udf/java/java_udf_context.h"
#include "exprs/udf/java/java_udf_reflection.h"
#include "exprs/udf/udf_strict.h"
#include "gutil/casts.h"
#include "jni.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

namespace starrocks {

class JavaUDAFAggregateFunction : public AggregateFunction {
public:
    using State = JavaUDAFState;

    bool is_exception_safe() const override { return false; }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state, size_t row_num) const final {
        CHECK(false) << "unreadable path";
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const final {
        // TODO merge
        const BinaryColumn* input_column = nullptr;
        if (column->is_nullable()) {
            auto* null_column = down_cast<const NullableColumn*>(column);
            input_column = down_cast<const BinaryColumn*>(null_column->data_column().get());
        } else {
            input_column = down_cast<const BinaryColumn*>(column);
        }
        Slice slice = input_column->get_slice(row_num);
        auto* udaf_ctx = get_java_udaf_context(ctx);
        DCHECK(udaf_ctx != nullptr);

        if (udaf_ctx->buffer->capacity() < slice.get_size()) {
            udaf_ctx->buffer_data.resize(slice.get_size());
            udaf_ctx->buffer =
                    std::make_unique<DirectByteBuffer>(udaf_ctx->buffer_data.data(), udaf_ctx->buffer_data.size());
        }
        JVMFunctionHelper::getInstance().clear(udaf_ctx->buffer.get(), ctx);
        memcpy(udaf_ctx->buffer_data.data(), slice.get_data(), slice.get_size());
        udaf_ctx->_func->merge(this->data(state).handle, udaf_ctx->buffer->handle());
    }

    void serialize_to_column([[maybe_unused]] FunctionContext* ctx, ConstAggDataPtr __restrict state,
                             Column* to) const final {
        BinaryColumn* column = nullptr;
        // TODO serialize
        if (to->is_nullable()) {
            auto* null_column = down_cast<NullableColumn*>(to);
            null_column->null_column_raw_ptr()->append(DATUM_NOT_NULL);
            column = down_cast<BinaryColumn*>(null_column->data_column_raw_ptr());
        } else {
            DCHECK(to->is_binary());
            column = down_cast<BinaryColumn*>(to);
        }

        size_t old_size = column->get_bytes().size();
        auto* udaf_ctx = get_java_udaf_context(ctx);
        DCHECK(udaf_ctx != nullptr);
        int serialize_size = udaf_ctx->_func->serialize_size(this->data(state).handle);
        if (udaf_ctx->buffer->capacity() < serialize_size) {
            udaf_ctx->buffer_data.resize(serialize_size);
            udaf_ctx->buffer =
                    std::make_unique<DirectByteBuffer>(udaf_ctx->buffer_data.data(), udaf_ctx->buffer_data.size());
        }
        JVMFunctionHelper::getInstance().clear(udaf_ctx->buffer.get(), ctx);

        udaf_ctx->_func->serialize(this->data(state).handle, udaf_ctx->buffer->handle());
        size_t new_size = old_size + serialize_size;
        column->get_bytes().resize(new_size);
        column->get_offset().emplace_back(new_size);
        memcpy(column->get_bytes().data() + old_size, udaf_ctx->buffer_data.data(), serialize_size);
    }

    void finalize_to_column([[maybe_unused]] FunctionContext* ctx, ConstAggDataPtr __restrict state,
                            Column* to) const final {
        auto* udaf_ctx = get_java_udaf_context(ctx);
        DCHECK(udaf_ctx != nullptr);
        jvalue val = udaf_ctx->_func->finalize(this->data(state).handle);
        // STRUCT-bearing return types route through append_jvalue's STRUCT path with the
        // cached UdfTypeDesc supplying formal record class info per nested STRUCT slot.
        auto st = append_jvalue(ctx->get_return_type(), udaf_ctx->ctx->finalize->method_desc[0].is_box, to, val,
                                ctx->error_if_overflow(), udaf_ctx->ctx->finalize_return_type_desc.handle());
        SET_FUNCTION_CONTEXT_ERR(st, ctx);
        RETURN_IF_UNLIKELY(!st.ok(), (void)0);
        release_jvalue(udaf_ctx->ctx->finalize->method_desc[0].is_box, val);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t batch_size,
                                     MutableColumnPtr& dst) const override {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* env = JVMHelper::getInstance().getEnv();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        // 1 convert input as state
        // 1.1 create state list
        auto rets =
                helper.batch_call(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->create->method.handle(), batch_size);
        RETURN_IF_UNLIKELY_NULL(rets, (void)0);
        LOCAL_REF_GUARD_ENV(env, rets);
        // 2 update the states with the rows to update; the states of the other rows are serialized as created
        auto rows = rows_to_update(ctx, src, batch_size);
        if (!rows.has_value() || (rows->size() > 0 && !update_for_serialize(ctx, env, udf_ctxs, rets, src, *rows))) {
            return;
        }
        // 3 get serialize size
        auto serialize_szs =
                (jintArray)helper.int_batch_call(ctx, rets, udf_ctxs->ctx->serialize_size->method.handle(), batch_size);
        RETURN_IF_UNLIKELY_NULL(serialize_szs, (void)0);
        LOCAL_REF_GUARD_ENV(env, serialize_szs);

        int length = env->GetArrayLength(serialize_szs);
        std::vector<int> slice_sz(length);
        env->GetIntArrayRegion(serialize_szs, 0, length, slice_sz.data());
        int totalLength = std::accumulate(slice_sz.begin(), slice_sz.end(), 0, [](auto l, auto r) { return l + r; });
        // 4 prepare serialize buffer
        udf_ctxs->buffer_data.resize(totalLength);
        udf_ctxs->buffer =
                std::make_unique<DirectByteBuffer>(udf_ctxs->buffer_data.data(), udf_ctxs->buffer_data.size());
        // chunk size
        auto buffer_array = JVMHelper::getInstance().create_object_array(udf_ctxs->buffer->handle(), batch_size);
        RETURN_IF_UNLIKELY_NULL(buffer_array, (void)0);
        LOCAL_REF_GUARD_ENV(env, buffer_array);
        jobject state_and_buffer[2] = {rets, buffer_array};
        helper.batch_update_state(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->serialize->method.handle(),
                                  state_and_buffer, 2);

        // 5 ready
        std::vector<Slice> slices(batch_size);
        int offsets = 0;
        for (int i = 0; i < batch_size; ++i) {
            slices[i] = Slice(udf_ctxs->buffer_data.data() + offsets, slice_sz[i]);
            offsets += slice_sz[i];
        }
        // append result to dst column
        CHECK(dst->append_strings(slices));
    }

    // State Data
    static State& data(AggDataPtr __restrict place) { return *reinterpret_cast<State*>(place); }
    static const State& data(ConstAggDataPtr __restrict place) { return *reinterpret_cast<const State*>(place); }

    // jclass
    // newInstance -> handle
    void create(FunctionContext* ctx, AggDataPtr __restrict ptr) const override {
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        new (ptr) State(udf_ctxs->_func->create());
    }

    // Call Destroy method
    void destroy(FunctionContext* ctx, AggDataPtr __restrict ptr) const override {
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        udf_ctxs->_func->destroy(data(ptr).handle);
        data(ptr).~State();
    }

    size_t size() const override { return sizeof(State); }

    size_t alignof_size() const override { return alignof(State); }

    // batch interface

    // Snapshot the per-arg UdfTypeDesc handles cached on the shared context. Slots whose
    // SQL subtree contains no STRUCT are stored as null-handle entries; the boxer falls
    // back to JavaArrayConverter for those subtrees.
    static std::vector<jobject> _collect_update_arg_type_descs(JavaUDAFUniqueContext* udf_ctxs) {
        std::vector<jobject> out;
        out.reserve(udf_ctxs->ctx->update_arg_type_descs.size());
        for (const auto& gref : udf_ctxs->ctx->update_arg_type_descs) {
            out.emplace_back(gref.handle());
        }
        return out;
    }

    void update_batch(FunctionContext* ctx, size_t batch_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        auto rows = rows_to_update(ctx, as_columns(ctx, columns), batch_size);
        if (!rows.has_value() || rows->size() == 0) {
            return;
        }
        if (!rows->is_all()) {
            // The rows that are left out are skipped like rows that are filtered out.
            _update_batch_selectively(ctx, batch_size, state_offset, columns, states, rows->left_out());
            return;
        }
        auto& helper = JVMFunctionHelper::getInstance();
        auto* env = JVMHelper::getInstance().getEnv();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        std::vector<jobject> args;
        int num_cols = ctx->get_num_args();
        env->PushLocalFrame(num_cols * 3 + 1);
        auto defer = DeferOp([env]() { env->PopLocalFrame(nullptr); });

        {
            auto states_arr = JavaDataTypeConverter::convert_to_states(ctx, states, state_offset, batch_size);
            RETURN_IF_UNLIKELY_NULL(states_arr, (void)0);
            auto arg_type_descs = _collect_update_arg_type_descs(udf_ctxs);
            auto st = JavaDataTypeConverter::convert_to_boxed_array(ctx, columns, num_cols, batch_size, &args,
                                                                    &arg_type_descs);
            SET_FUNCTION_CONTEXT_ERR(st, ctx);
            RETURN_IF_UNLIKELY(!st.ok(), (void)0);
            helper.batch_update(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->update->method.handle(), states_arr,
                                args.data(), args.size());
        }
    }

    void update_batch_selectively(FunctionContext* ctx, size_t batch_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        auto rows = rows_to_update(ctx, as_columns(ctx, columns), batch_size);
        if (!rows.has_value() || rows->size() == 0) {
            return;
        }
        _update_batch_selectively(ctx, batch_size, state_offset, columns, states, rows->left_out_with(filter));
    }

    void update_batch_single_state(FunctionContext* ctx, size_t batch_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        Columns args = as_columns(ctx, columns);
        auto rows = rows_to_update(ctx, args, batch_size);
        if (!rows.has_value() || rows->size() == 0) {
            return;
        }
        Columns selected = select_udf_arguments(*rows, args);
        std::vector<const Column*> selected_ptrs = raw_pointers(selected);
        _update_batch_single_state(ctx, rows->size(), selected_ptrs.data(), state);
    }

    // update() for the rows that `filter` does not mark (filter[i] == 0).
    void _update_batch_selectively(FunctionContext* ctx, size_t batch_size, size_t state_offset, const Column** columns,
                                   AggDataPtr* states, const Filter& filter) const {
        auto* env = JVMHelper::getInstance().getEnv();
        auto& helper = JVMFunctionHelper::getInstance();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        std::vector<jobject> args;
        int num_cols = ctx->get_num_args();
        env->PushLocalFrame(num_cols * 3 + 1);
        auto defer = DeferOp([env = env]() { env->PopLocalFrame(nullptr); });
        {
            auto states_arr = JavaDataTypeConverter::convert_to_states_with_filter(ctx, states, state_offset,
                                                                                   filter.data(), batch_size);
            RETURN_IF_UNLIKELY_NULL(states_arr, (void)0);
            auto arg_type_descs = _collect_update_arg_type_descs(udf_ctxs);
            auto st = JavaDataTypeConverter::convert_to_boxed_array(ctx, columns, num_cols, batch_size, &args,
                                                                    &arg_type_descs);
            SET_FUNCTION_CONTEXT_ERR(st, ctx);
            RETURN_IF_UNLIKELY(!st.ok(), (void)0);
            helper.batch_update_if_not_null(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->update->method.handle(),
                                            states_arr, args.data(), args.size());
        }
    }

    // update() for every row of `columns` into one state. update_batch_single_state() calls it after dealing
    // with the NULL arguments.
    virtual void _update_batch_single_state(FunctionContext* ctx, size_t batch_size, const Column** columns,
                                            AggDataPtr __restrict state) const {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        auto* env = JVMHelper::getInstance().getEnv();
        std::vector<jobject> args;
        int num_cols = ctx->get_num_args();
        env->PushLocalFrame(num_cols * 3 + 1);
        auto defer = DeferOp([env = env]() { env->PopLocalFrame(nullptr); });
        {
            auto arg_type_descs = _collect_update_arg_type_descs(udf_ctxs);
            auto st = JavaDataTypeConverter::convert_to_boxed_array(ctx, columns, num_cols, batch_size, &args,
                                                                    &arg_type_descs);
            SET_FUNCTION_CONTEXT_ERR(st, ctx);
            RETURN_IF_UNLIKELY(!st.ok(), (void)0);

            auto* stub = udf_ctxs->update_batch_call_stub.get();
            auto state_handle = this->data(state).handle;
            helper.batch_update_single(stub, state_handle, args.data(), num_cols, batch_size);
        }
    }

    // This is only used to get portion of the entire binary column
    template <class StatesProvider, class MergeCaller>
    void _merge_batch_process(FunctionContext* ctx, StatesProvider&& states_provider, MergeCaller&& caller,
                              const Column* column, size_t start, size_t size) const {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* env = JVMHelper::getInstance().getEnv();
        // get state lists
        auto state_array = states_provider();
        RETURN_IF_UNLIKELY_NULL(state_array, (void)0);
        LOCAL_REF_GUARD_ENV(env, state_array);

        // prepare buffer
        auto serialized_column =
                ColumnHelper::get_binary_column(const_cast<Column*>(ColumnHelper::get_data_column(column)));

        auto& serialized_bytes = serialized_column->get_bytes();
        const auto& offsets = serialized_column->get_offset();

        const size_t java_max_buffer_size = std::numeric_limits<int>::max();
        if (offsets.is_large() || offsets.back() > java_max_buffer_size ||
            serialized_bytes.size() > java_max_buffer_size ||
            offsets.size() > java_max_buffer_size / sizeof(uint32_t)) {
            ctx->set_error("Java UDAF does not support BinaryColumn with large offsets or bytes");
            return;
        }

        const auto& offsets_buf = offsets.small_storage();
        auto buffer_array_or =
                helper.batch_create_bytebuf(serialized_bytes.data(), offsets_buf.data(), start, start + size);
        if (!buffer_array_or.ok()) {
            ctx->set_error(std::string(buffer_array_or.status().message()).c_str());
            return;
        }
        jobject buffer_array = buffer_array_or.value();
        LOCAL_REF_GUARD_ENV(env, buffer_array);
        // batch call merge
        caller(state_array, buffer_array);
    }

    void merge_batch(FunctionContext* ctx, size_t batch_size, size_t state_offset, const Column* column,
                     AggDataPtr* states) const override {
        // batch merge
        auto& helper = JVMFunctionHelper::getInstance();
        auto* env = JVMHelper::getInstance().getEnv();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);

        auto provider = [&]() {
            auto state_id_list = JavaDataTypeConverter::convert_to_states(ctx, states, state_offset, batch_size);
            RETURN_IF_UNLIKELY_NULL(state_id_list, state_id_list);
            LOCAL_REF_GUARD_ENV(env, state_id_list);
            auto state_array = helper.convert_handles_to_jobjects(ctx, state_id_list);
            return state_array;
        };
        auto merger = [&](jobject state_array, jobject buffer_array) {
            jobject state_and_buffer[2] = {state_array, buffer_array};
            helper.batch_update_state(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->merge->method.handle(),
                                      state_and_buffer, 2);
        };
        _merge_batch_process(ctx, std::move(provider), std::move(merger), column, 0, batch_size);
    }

    void merge_batch_selectively(FunctionContext* ctx, size_t batch_size, size_t state_offset, const Column* column,
                                 AggDataPtr* states, const Filter& filter) const override {
        // batch merge
        auto& helper = JVMFunctionHelper::getInstance();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);

        auto provider = [&]() {
            auto state_id_list = JavaDataTypeConverter::convert_to_states_with_filter(ctx, states, state_offset,
                                                                                      filter.data(), batch_size);
            return state_id_list;
        };
        auto merger = [&](jobject state_array, jobject buffer_array) {
            jobject state_and_buffer[] = {buffer_array};
            helper.batch_update_if_not_null(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->merge->method.handle(),
                                            state_array, state_and_buffer, 1);
        };
        _merge_batch_process(ctx, std::move(provider), std::move(merger), column, 0, batch_size);
    }

    void merge_batch_single_state(FunctionContext* ctx, AggDataPtr __restrict state, const Column* column, size_t start,
                                  size_t size) const override {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        auto* env = JVMHelper::getInstance().getEnv();
        auto provider = [&]() {
            auto state_handle = reinterpret_cast<JavaUDAFState*>(state)->handle;
            auto res = helper.convert_handle_to_jobject(ctx, state_handle);
            LOCAL_REF_GUARD_ENV(env, res);
            return JVMHelper::getInstance().create_object_array(res, size);
        };
        auto merger = [&](jobject state_array, jobject buffer_array) {
            jobject state_and_buffer[2] = {state_array, buffer_array};
            helper.batch_update_state(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->merge->method.handle(),
                                      state_and_buffer, 2);
        };
        _merge_batch_process(ctx, std::move(provider), std::move(merger), column, start, size);
    }

    void batch_serialize(FunctionContext* ctx, size_t batch_size, const Buffer<AggDataPtr>& agg_states,
                         size_t state_offset, Column* to) const override {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* env = JVMHelper::getInstance().getEnv();
        auto* udf_ctxs = get_java_udaf_context(ctx);

        const size_t origin_chunk_size = to->size();
        auto defer = DeferOp([&]() {
            // we must keep column num_rows equals with expected numbers
            if (to->size() != batch_size + origin_chunk_size) {
                DCHECK(ctx->has_error());
                to->append_default(origin_chunk_size + batch_size - to->size());
            }
        });

        // step 1 get state lists
        auto states = const_cast<AggDataPtr*>(agg_states.data());
        auto state_id_list = JavaDataTypeConverter::convert_to_states(ctx, states, state_offset, batch_size);
        RETURN_IF_UNLIKELY_NULL(state_id_list, (void)0);
        LOCAL_REF_GUARD_ENV(env, state_id_list);

        auto state_array = helper.convert_handles_to_jobjects(ctx, state_id_list);
        RETURN_IF_UNLIKELY_NULL(state_array, (void)0);
        LOCAL_REF_GUARD_ENV(env, state_array);

        // step 2 serialize size
        auto serialize_szs = (jintArray)helper.int_batch_call(
                ctx, state_array, udf_ctxs->ctx->serialize_size->method.handle(), batch_size);
        RETURN_IF_UNLIKELY_NULL(serialize_szs, (void)0);
        LOCAL_REF_GUARD_ENV(env, serialize_szs);

        int length = env->GetArrayLength(serialize_szs);
        std::vector<int> slice_sz(length);
        env->GetIntArrayRegion(serialize_szs, 0, length, slice_sz.data());
        int totalLength = std::accumulate(slice_sz.begin(), slice_sz.end(), 0, [](auto l, auto r) { return l + r; });
        // step 3 prepare serialize buffer
        udf_ctxs->buffer_data.resize(totalLength);
        udf_ctxs->buffer =
                std::make_unique<DirectByteBuffer>(udf_ctxs->buffer_data.data(), udf_ctxs->buffer_data.size());

        // step 4 call serialize
        auto buffer_array = JVMHelper::getInstance().create_object_array(udf_ctxs->buffer->handle(), batch_size);
        LOCAL_REF_GUARD_ENV(env, buffer_array);
        jobject state_and_buffer[2] = {state_array, buffer_array};
        helper.batch_update_state(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->serialize->method.handle(),
                                  state_and_buffer, 2);

        int offsets = 0;
        std::vector<Slice> slices(batch_size);
        for (int i = 0; i < batch_size; ++i) {
            slices[i] = Slice(udf_ctxs->buffer_data.data() + offsets, slice_sz[i]);
            offsets += slice_sz[i];
        }
        CHECK(to->append_strings(slices));
    }

    void batch_finalize(FunctionContext* ctx, size_t batch_size, const Buffer<AggDataPtr>& agg_states,
                        size_t state_offset, Column* to) const override {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* env = JVMHelper::getInstance().getEnv();
        auto* udf_ctxs = get_java_udaf_context(ctx);

        const size_t origin_chunk_size = to->size();
        auto defer = DeferOp([&]() {
            // we must keep column num_rows equals with expected numbers
            if (to->size() != batch_size + origin_chunk_size) {
                DCHECK(ctx->has_error());
                to->append_default(origin_chunk_size + batch_size - to->size());
            }
        });

        // 1. get state list
        auto states = const_cast<AggDataPtr*>(agg_states.data());
        auto state_id_list = JavaDataTypeConverter::convert_to_states(ctx, states, state_offset, batch_size);
        RETURN_IF_UNLIKELY_NULL(state_id_list, (void)0);
        LOCAL_REF_GUARD_ENV(env, state_id_list);

        auto state_array = helper.convert_handles_to_jobjects(ctx, state_id_list);
        RETURN_IF_UNLIKELY_NULL(state_array, (void)0);
        LOCAL_REF_GUARD_ENV(env, state_array);
        // 2. batch call finalize
        CHECK(to->empty());
        // 3. get result from column
        auto res = helper.batch_call(ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->finalize->method.handle(),
                                     &state_array, 1, batch_size);
        RETURN_IF_UNLIKELY_NULL(res, (void)0);
        LOCAL_REF_GUARD_ENV(env, res);

        // Use the SQL return type's logical type/scale rather than the Java-parsed method
        // descriptor type. For DECIMAL, method_desc[0].type is a coarse BigDecimal sentinel;
        // the true precision/scale lives on the UDAF's declared return type.
        const auto& return_type = ctx->get_return_type();
        jobject return_desc = udf_ctxs->ctx->finalize_return_type_desc.handle();
        auto write_result = [&](Column* col) {
            if (return_desc != nullptr) {
                // STRUCT subtree in the return: route through the unified Java writeResult,
                // which walks the UdfTypeDesc tree and drains records / lists / maps /
                // scalars into the native column tree.
                auto st = helper.write_result(res, static_cast<int>(batch_size), reinterpret_cast<jlong>(col),
                                              return_desc, ctx->error_if_overflow());
                SET_FUNCTION_CONTEXT_ERR(st, ctx);
                return;
            }
            // The unified writer dispatches DECIMAL types internally; precision/scale
            // and the overflow flag are ignored for non-DECIMAL slots.
            helper.get_result_from_boxed_array(ctx, return_type.type, col, res, batch_size, return_type.precision,
                                               return_type.scale, ctx->error_if_overflow());
        };
        // For nullable inputs, our UDAF does not produce nullable results
        if (!to->is_nullable()) {
            MutableColumnPtr wrapper = const_cast<Column*>(to)->as_mutable_ptr();
            auto output = NullableColumn::create(std::move(wrapper), NullColumn::create());
            write_result(output.get());
        } else {
            write_result(to);
            (void)ColumnHelper::update_nested_has_null(to);
            down_cast<NullableColumn*>(to)->update_has_null();
        }
    }

    std::string get_name() const override { return "java_udaf"; }

protected:
    // The rows of `columns` to call update() with. On an error, sets it on `ctx` and returns nothing.
    static std::optional<RowSelection> rows_to_update(FunctionContext* ctx, const Columns& columns, size_t num_rows) {
        auto rows = get_java_udaf_context(ctx)->null_policy.select_rows(columns, num_rows);
        if (!rows.ok()) {
            ctx->set_error(std::string(rows.status().message()).c_str());
            return std::nullopt;
        }
        return std::move(rows).value();
    }

    // Calls update() with the rows `rows` of `src`, the input of convert_to_serialize_format(), and their states
    // from `rets`. Returns false, with the error set on `ctx`, if the input cannot be converted.
    static bool update_for_serialize(FunctionContext* ctx, JNIEnv* env, JavaUDAFUniqueContext* udf_ctxs, jobject rets,
                                     const Columns& src, const RowSelection& rows) {
        jobject selected_states = nullptr;
        LOCAL_REF_GUARD_ENV(env, selected_states);
        if (!rows.is_all()) {
            selected_states = select_objects(env, static_cast<jobjectArray>(rets), rows);
            RETURN_IF_UNLIKELY_NULL(selected_states, false);
        }
        // args[0] is the states, which the caller or the guard above deletes; the defer deletes the others.
        std::vector<jobject> args{selected_states != nullptr ? selected_states : rets};
        DeferOp defer = DeferOp([&]() {
            for (size_t i = 1; i < args.size(); ++i) {
                if (args[i]) {
                    env->DeleteLocalRef(args[i]);
                }
            }
        });
        Columns selected = select_udf_arguments(rows, src);
        std::vector<const Column*> selected_ptrs = raw_pointers(selected);
        auto arg_type_descs = _collect_update_arg_type_descs(udf_ctxs);
        auto st = JavaDataTypeConverter::convert_to_boxed_array(ctx, selected_ptrs.data(), ctx->get_num_args(),
                                                                rows.size(), &args, &arg_type_descs);
        SET_FUNCTION_CONTEXT_ERR(st, ctx);
        RETURN_IF_UNLIKELY(!st.ok(), false);
        JVMFunctionHelper::getInstance().batch_update_state(
                ctx, udf_ctxs->handle.handle(), udf_ctxs->ctx->update->method.handle(), args.data(), args.size());
        return true;
    }

    // A new Object[] of the elements of `objects` for the rows `rows`.
    static jobjectArray select_objects(JNIEnv* env, jobjectArray objects, const RowSelection& rows) {
        jclass object_class = env->FindClass("java/lang/Object");
        if (object_class == nullptr) {
            return nullptr;
        }
        jobjectArray selected = env->NewObjectArray(static_cast<jsize>(rows.size()), object_class, nullptr);
        env->DeleteLocalRef(object_class);
        if (selected == nullptr) {
            return nullptr;
        }
        const jsize num_rows = env->GetArrayLength(objects);
        for (jsize i = 0, to = 0; i < num_rows; ++i) {
            if (rows.contains(i)) {
                jobject element = env->GetObjectArrayElement(objects, i);
                env->SetObjectArrayElement(selected, to++, element);
                env->DeleteLocalRef(element);
            }
        }
        return selected;
    }

    static Columns as_columns(FunctionContext* ctx, const Column** columns) {
        Columns result;
        result.reserve(ctx->get_num_args());
        for (int i = 0; i < ctx->get_num_args(); ++i) {
            result.push_back(columns[i]->get_ptr());
        }
        return result;
    }

    static std::vector<const Column*> raw_pointers(const Columns& columns) {
        std::vector<const Column*> ptrs;
        ptrs.reserve(columns.size());
        for (const auto& column : columns) {
            ptrs.push_back(column.get());
        }
        return ptrs;
    }
};

// Vectorized ("input"="arrow") Java UDAF. Isolates the arrow calling convention from the shared
// JavaUDAFAggregateFunction: it reuses the base for create/merge/serialize/finalize (which don't
// touch raw input columns) and overrides only the update paths. Arrow input fits only the
// single-state path (whole batch -> one state), i.e. global / sorted aggregation; the interleaved
// hash GROUP BY paths are rejected. Selected at the factory when input="arrow".
class ArrowJavaUDAFAggregateFunction final : public JavaUDAFAggregateFunction {
public:
    static constexpr const char* kGroupByUnsupported =
            "arrow-input UDAF is only supported for global / sorted aggregation, not GROUP BY";

    // Single-state update: convert the whole batch to Arrow and invoke update(State, FieldVector...)
    // via com.starrocks.udf.ArrowUDFHelper.batchUpdateSingle over the C Data Interface.
    void _update_batch_single_state(FunctionContext* ctx, size_t batch_size, const Column** columns,
                                    AggDataPtr __restrict state) const override {
        auto& helper = JVMFunctionHelper::getInstance();
        auto* udf_ctxs = get_java_udaf_context(ctx);
        DCHECK(udf_ctxs != nullptr);
        auto* env = JVMHelper::getInstance().getEnv();
        env->PushLocalFrame(16);
        auto defer = DeferOp([env]() { env->PopLocalFrame(nullptr); });

        int num_cols = ctx->get_num_args();
        std::vector<TypeDescriptor> arg_types(num_cols);
        for (int i = 0; i < num_cols; ++i) {
            arg_types[i] = *ctx->get_arg_type(i);
        }

        ExportedArrowBatch input;
        auto st = input.export_columns(batch_size, columns, num_cols, arg_types.data());
        SET_FUNCTION_CONTEXT_ERR(st, ctx);
        RETURN_IF_UNLIKELY(!st.ok(), (void)0);

        auto helper_cls = arrow_udf_helper_class();
        SET_FUNCTION_CONTEXT_ERR(helper_cls.status(), ctx);
        RETURN_IF_UNLIKELY(!helper_cls.ok(), (void)0);
        jmethodID mid = env->GetStaticMethodID(helper_cls.value(), "batchUpdateSingle",
                                               "(Ljava/lang/Object;Ljava/lang/reflect/Method;Ljava/lang/Object;JJ)V");
        CHECK_UDF_CALL_EXCEPTION(env, ctx);

        jobject state_obj = helper.convert_handle_to_jobject(ctx, this->data(state).handle);
        env->CallStaticVoidMethod(helper_cls.value(), mid, udf_ctxs->handle.handle(),
                                  udf_ctxs->ctx->update->method.handle(), state_obj, input.schema_addr(),
                                  input.array_addr());
        CHECK_UDF_CALL_EXCEPTION(env, ctx);
    }

    // Interleaved (per-row group routing) paths cannot hand a whole-batch FieldVector to one state.
    void update_batch(FunctionContext* ctx, size_t, size_t, const Column**, AggDataPtr*) const override {
        ctx->set_error(kGroupByUnsupported);
    }
    void update_batch_selectively(FunctionContext* ctx, size_t, size_t, const Column**, AggDataPtr*,
                                  const Filter&) const override {
        ctx->set_error(kGroupByUnsupported);
    }
    void convert_to_serialize_format(FunctionContext* ctx, const Columns&, size_t, MutableColumnPtr&) const override {
        ctx->set_error(kGroupByUnsupported);
    }

    std::string get_name() const override { return "arrow_java_udaf"; }
};
} // namespace starrocks
