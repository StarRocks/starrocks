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

#include "base/simd/simd.h"
#include "base/string/offset_string_cmp.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "exprs/function_helper.h"
#include "typeinfo"
#include "types/logical_type.h"

namespace starrocks {

template <bool IsNe>
struct BinaryStringEqNeKernel {
    template <typename LType, typename RType, typename ResultType>
    static inline ResultType apply(const LType& l, const RType& r) {
        bool eq = false;
        if constexpr (std::is_same_v<LType, Slice> && std::is_same_v<RType, Slice>) {
            eq = (l.size == r.size) && (l.size == 0 || l == r);
        } else {
            eq = (l == r);
        }
        return static_cast<ResultType>(eq ^ IsNe);
    }

    template <typename ResultType, typename OffsetT>
    static void eval_binary_vector_const(const OffsetT* __restrict offsets, const uint8_t* __restrict lhs_base,
                                         size_t lhs_total_bytes, const Slice& rhs, int size,
                                         ResultType* __restrict dst) requires(sizeof(ResultType) == 1) {
        constexpr auto kMode = IsNe ? OffsetStringMatchMode::NOT_EQUALS : OffsetStringMatchMode::EQUALS;
        eval_offset_string_const<kMode, OffsetT, ResultType>(offsets, lhs_base, lhs_total_bytes, rhs,
                                                             static_cast<size_t>(size), dst);
    }

    template <typename ResultType, typename OffsetT>
    static void eval_binary_const_vector(const Slice& lhs, const OffsetT* __restrict offsets,
                                         const uint8_t* __restrict rhs_base, size_t rhs_total_bytes, int size,
                                         ResultType* __restrict dst) requires(sizeof(ResultType) == 1) {
        eval_binary_vector_const<ResultType, OffsetT>(offsets, rhs_base, rhs_total_bytes, lhs, size, dst);
    }

    template <typename ResultType, typename OffsetT1, typename OffsetT2>
    static void eval_binary_vector_vector(const OffsetT1* __restrict off1, const uint8_t* __restrict base1,
                                          const OffsetT2* __restrict off2, const uint8_t* __restrict base2, int size,
                                          ResultType* __restrict dst) requires(sizeof(ResultType) == 1) {
        eval_offset_string_vec<IsNe, OffsetT1, OffsetT2, ResultType>(off1, base1, off2, base2,
                                                                     static_cast<size_t>(size), dst);
    }
};

class ResultNopCheck {
    template <typename Type, typename ResultType>
    static inline ResultType apply(const Type& VALUE) {
        return false;
    }
};

/**
 * Execute vector vector operator function
 * @param OP: the operations impl, like NullUnion
 */

template <typename OP>
class BaseBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr vector_vector(const ColumnPtr& v1, const ColumnPtr& v2) {
        using LCppType = RunTimeCppType<LType>;
        using RCppType = RunTimeCppType<RType>;
        using ResultCppType = RunTimeCppType<ResultType>;
        using ResultColumnType = RunTimeColumnType<ResultType>;

        const int s = std::min(v1->size(), v2->size());

        auto result = ResultColumnType::create();
        result->resize_uninitialized(v1->size());
        auto* data3 = result->get_data().data();

        if constexpr (lt_is_string_or_binary<LType> && lt_is_string_or_binary<RType>) {
            const auto* col1 = ColumnHelper::cast_to_raw<LType>(v1);
            const auto* col2 = ColumnHelper::cast_to_raw<RType>(v2);
            const uint8_t* lhs_base = col1->raw_bytes();
            const uint8_t* rhs_base = col2->raw_bytes();
            col1->get_offset().visit_storage([&](const auto& off1) {
                const auto* off1_ptr = off1.data();
                col2->get_offset().visit_storage([&](const auto& off2) {
                    const auto* off2_ptr = off2.data();
                    if constexpr (requires {
                                      OP::template eval_binary_vector_vector<ResultCppType>(
                                              off1_ptr, lhs_base, off2_ptr, rhs_base, s, data3);
                                  }) {
                        OP::template eval_binary_vector_vector<ResultCppType>(off1_ptr, lhs_base, off2_ptr, rhs_base, s,
                                                                              data3);
                    } else {
                        for (int i = 0; i < s; ++i) {
                            const auto o1 = off1_ptr[i];
                            const auto o2 = off2_ptr[i];
                            const Slice lhs(lhs_base + o1, off1_ptr[i + 1] - o1);
                            const Slice rhs(rhs_base + o2, off2_ptr[i + 1] - o2);
                            data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(lhs, rhs);
                        }
                    }
                });
            });
        } else if constexpr (lt_is_string_or_binary<LType> || lt_is_string_or_binary<RType> ||
                             lt_is_object_family<LType> || lt_is_object_family<RType>) {
            const auto r1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data();
            const auto r2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data();
            for (int i = 0; i < s; ++i) {
                data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(r1[i], r2[i]);
            }
        } else {
            // Use raw pointers for auto-vectorization to optimize performance with fixed-length values.
            auto* data1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data().data();
            auto* data2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data().data();
            for (int i = 0; i < s; ++i) {
                data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(data1[i], data2[i]);
            }
        }

        return result;
    }

    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr const_vector(const ColumnPtr& v1, const ColumnPtr& v2) {
        using LCppType = RunTimeCppType<LType>;
        using RCppType = RunTimeCppType<RType>;
        using ResultCppType = RunTimeCppType<ResultType>;
        using ResultColumnType = RunTimeColumnType<ResultType>;

        int size = v2->size();
        auto result = ResultColumnType::create();
        result->resize_uninitialized(size);
        auto* data3 = result->get_data().data();

        if constexpr (lt_is_string_or_binary<LType> && lt_is_string_or_binary<RType>) {
            const Slice lhs = ColumnHelper::cast_to_raw<LType>(v1)->get_slice(0);
            const auto* col2 = ColumnHelper::cast_to_raw<RType>(v2);
            const uint8_t* rhs_base = col2->raw_bytes();
            const size_t rhs_total_bytes = col2->get_immutable_bytes().size();
            col2->get_offset().visit_storage([&](const auto& offsets) {
                const auto* off_ptr = offsets.data();
                if constexpr (requires {
                                  OP::template eval_binary_const_vector<ResultCppType>(lhs, off_ptr, rhs_base,
                                                                                       rhs_total_bytes, size, data3);
                              }) {
                    OP::template eval_binary_const_vector<ResultCppType>(lhs, off_ptr, rhs_base, rhs_total_bytes, size,
                                                                         data3);
                } else {
                    for (int i = 0; i < size; ++i) {
                        const auto off = off_ptr[i];
                        const Slice rhs(rhs_base + off, off_ptr[i + 1] - off);
                        data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(lhs, rhs);
                    }
                }
            });
        } else if constexpr (lt_is_string_or_binary<LType> || lt_is_string_or_binary<RType> ||
                             lt_is_object_family<LType> || lt_is_object_family<RType>) {
            const auto data1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data()[0];
            const auto data2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data();
            for (int i = 0; i < size; ++i) {
                data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(data1, data2[i]);
            }
        } else {
            // Use raw pointers for auto-vectorization to optimize performance with fixed-length values.
            const auto data1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data()[0];
            const auto* data2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data().data();
            for (int i = 0; i < size; ++i) {
                data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(data1, data2[i]);
            }
        }

        return result;
    }

    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr vector_const(const ColumnPtr& v1, const ColumnPtr& v2) {
        using LCppType = RunTimeCppType<LType>;
        using RCppType = RunTimeCppType<RType>;
        using ResultCppType = RunTimeCppType<ResultType>;
        using ResultColumnType = RunTimeColumnType<ResultType>;

        int size = v1->size();
        auto result = ResultColumnType::create();
        result->resize_uninitialized(size);
        auto& r3 = result->get_data();
        auto* data3 = r3.data();

        if constexpr (lt_is_string_or_binary<LType> && lt_is_string_or_binary<RType>) {
            const auto* col1 = ColumnHelper::cast_to_raw<LType>(v1);
            const Slice rhs = ColumnHelper::cast_to_raw<RType>(v2)->get_slice(0);
            const uint8_t* lhs_base = col1->raw_bytes();
            const size_t lhs_total_bytes = col1->get_immutable_bytes().size();
            col1->get_offset().visit_storage([&](const auto& offsets) {
                const auto* off_ptr = offsets.data();
                if constexpr (requires {
                                  OP::template eval_binary_vector_const<ResultCppType>(
                                          off_ptr, lhs_base, lhs_total_bytes, rhs, size, data3);
                              }) {
                    OP::template eval_binary_vector_const<ResultCppType>(off_ptr, lhs_base, lhs_total_bytes, rhs, size,
                                                                         data3);
                } else {
                    for (int i = 0; i < size; ++i) {
                        const auto off = off_ptr[i];
                        const Slice lhs(lhs_base + off, off_ptr[i + 1] - off);
                        data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(lhs, rhs);
                    }
                }
            });
        } else if constexpr (lt_is_string_or_binary<LType> || lt_is_string_or_binary<RType> ||
                             lt_is_object_family<LType> || lt_is_object_family<RType>) {
            auto data2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data()[0];
            const auto data1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data();
            for (int i = 0; i < size; ++i) {
                data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(data1[i], data2);
            }
        } else {
            // Use raw pointers for auto-vectorization to optimize performance with fixed-length values.
            auto data2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data()[0];
            const auto* data1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data().data();
            for (int i = 0; i < size; ++i) {
                data3[i] = OP::template apply<LCppType, RCppType, ResultCppType>(data1[i], data2);
            }
        }

        return result;
    }

    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr const_const(const ColumnPtr& v1, const ColumnPtr& v2) {
        using LCppType = RunTimeCppType<LType>;
        using RCppType = RunTimeCppType<RType>;
        using ResultCppType = RunTimeCppType<ResultType>;
        using ResultColumnType = RunTimeColumnType<ResultType>;

        auto result = ResultColumnType::create();
        result->resize_uninitialized(1);
        auto& r3 = result->get_data();

        const auto r1 = ColumnHelper::cast_to_raw<LType>(v1)->immutable_data();
        const auto r2 = ColumnHelper::cast_to_raw<RType>(v2)->immutable_data();
        r3[0] = OP::template apply<LCppType, RCppType, ResultCppType>(r1[0], r2[0]);

        return result;
    }
};

/**
 * First: open const column
 * Then: execute actual operations
 * @param OP
 */
template <typename OP>
class UnpackConstColumnBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        if (!v1->is_constant() && !v2->is_constant()) {
            return BaseBinaryFunction<OP>::template vector_vector<LType, RType, ResultType>(v1, v2);

        } else if (!v1->is_constant() && v2->is_constant()) {
            const ColumnPtr& data2 = ColumnHelper::as_raw_column<ConstColumn>(v2)->data_column();

            return BaseBinaryFunction<OP>::template vector_const<LType, RType, ResultType>(v1, data2);
        } else if (v1->is_constant() && !v2->is_constant()) {
            const ColumnPtr& data1 = ColumnHelper::as_raw_column<ConstColumn>(v1)->data_column();

            return BaseBinaryFunction<OP>::template const_vector<LType, RType, ResultType>(data1, v2);
        } else {
            const ColumnPtr& data1 = ColumnHelper::as_raw_column<ConstColumn>(v1)->data_column();
            const ColumnPtr& data2 = ColumnHelper::as_raw_column<ConstColumn>(v2)->data_column();

            auto result = BaseBinaryFunction<OP>::template const_const<LType, RType, ResultType>(data1, data2);

            return ConstColumn::create(result, v1->size());
        }
    }
};

/**
 * First: union nullable column
 * Then: execute FN function
 *
 * The function use for union nullable column, result is NullableColumn or actual data column,
 * like function:
 *      ColumnPtr add(NullableColumn<NullColumn, Int32Column> a,
 *                    NullableColumn<NullColumn, Int32Column> b)
 *
 * The result will be NullableColumn<NullColumn, Int32Column>, we should union a.NullColumn and
 * b.NullColumn, and compute a.Int32Column + b.Int32Column.
 *
 * @param FN the actual function
 */
template <typename FN>
class UnionNullableColumnBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        if (v1->only_null() || v2->only_null()) {
            return ColumnHelper::create_const_null_column(v1->size());
        }

        const ColumnPtr& data1 = FunctionHelper::get_data_column_of_nullable(v1);
        const ColumnPtr& data2 = FunctionHelper::get_data_column_of_nullable(v2);

        ColumnPtr data_result = FN::template evaluate<LType, RType, ResultType>(data1, data2);
        if (v1->has_null() || v2->has_null()) {
            // two NOT-nullable column can generate a {nullable, not-nullable, const, const-null} column
            // because when decimal overflow checking is enabled, overflow results will yield NULL.
            NullColumnPtr null_flags = FunctionHelper::union_nullable_column(v1, v2);
            return FunctionHelper::merge_column_and_null_column(std::move(data_result), std::move(null_flags));
        } else {
            return data_result;
        }
    }

    template <LogicalType Type>
    static inline ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        return evaluate<Type, Type, Type>(v1, v2);
    }

    template <LogicalType Type, LogicalType ResultType>
    static inline ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        return evaluate<Type, Type, ResultType>(v1, v2);
    }
};

template <typename FN, typename NULL_OP = ResultNopCheck>
class CheckOutputBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        ColumnPtr data_result = FN::template evaluate<LType, RType, ResultType>(v1, v2);

        if constexpr (!std::is_same<NULL_OP, ResultNopCheck>::value) {
            ColumnPtr data;
            if (data_result->is_constant()) {
                if (data_result->only_null()) {
                    return data_result;
                }
                data = ColumnHelper::as_column<ConstColumn>(data_result)->data_column();
            } else {
                data = data_result;
            }

            NullColumn::MutablePtr null_flags;
            if (data->is_nullable()) {
                auto nullable_column = ColumnHelper::as_raw_column<NullableColumn>(data);
                null_flags = NullColumn::static_pointer_cast(Column::mutate(nullable_column->null_column()));
            } else {
                null_flags = RunTimeColumnType<TYPE_NULL>::create();
                null_flags->resize(data->size());
            }
            const auto& real_data =
                    ColumnHelper::cast_to_raw<ResultType>(FunctionHelper::get_data_column_of_nullable(data).get());

            // Avoid calling virtual fuctions `size` in for loop
            const auto size = data->size();

            for (size_t i = 0; i < size; ++i) {
                // DO NOT overwrite null flag if it is already set
                null_flags->get_data()[i] |=
                        NULL_OP::template apply<RunTimeCppType<ResultType>, RunTimeCppType<TYPE_BOOLEAN>>(
                                real_data->immutable_data()[i]);
            }

            if (data->is_nullable()) {
                // null flag may be changed, so update here manually
                ColumnHelper::as_raw_column<NullableColumn>(data)->update_has_null();
            } else {
                if (SIMD::count_nonzero(null_flags->get_data())) {
                    auto null_result = NullableColumn::create(data, null_flags);
                    if (data_result->is_constant()) {
                        return ConstColumn::create(std::move(null_result), data_result->size());
                    }
                    return null_result;
                }
            }
        }

        return data_result;
    }
};

/**
 * First: execute PRODUCE_NULL_OP function
 * Then: union nullable column and the PRODUCE_NULL_OP's result column
 * Last: execute OP function
 *
 * @param PRODUCE_NULL_FN produce null function
 * @param FN the actual operation
 */
template <typename PRODUCE_NULL_FN, typename FN>
class ProduceNullableColumnBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        if (v1->only_null() || v2->only_null()) {
            return ColumnHelper::create_const_null_column(v1->size());
        }

        // UnpackConstColumnBinaryFunction will return const column if v1 and v2 all const column,
        // should avoid the case.
        if (v1->is_constant() && v2->is_constant()) {
            const ColumnPtr& data2 = ColumnHelper::as_column<ConstColumn>(v2)->data_column();

            auto null_result = NullColumn::static_pointer_cast(
                    PRODUCE_NULL_FN::template evaluate<LType, RType, TYPE_NULL>(v1, data2));

            // is null, return only null
            if (1 == null_result->immutable_data()[0]) {
                return ColumnHelper::create_const_null_column(v1->size());
            } else {
                // not null return const column
                return FN::template evaluate<LType, RType, ResultType>(v1, v2);
            }
        }

        if (!v1->is_nullable() && !v2->is_nullable()) {
            NullColumnPtr null_result = NullColumn::static_pointer_cast(
                    PRODUCE_NULL_FN::template evaluate<LType, RType, TYPE_NULL>(v1, v2));

            ColumnPtr data_result = FN::template evaluate<LType, RType, ResultType>(v1, v2);
            // for decimal arithmetics, non-nullable lhs op non-nullable rhs maybe produce a nullable result if
            // result overflows. so we must merge null_result generated by PRODUCE_NULL_FN and null_column of the
            // data_result.
            if constexpr (lt_is_decimal<ResultType>) {
                return FunctionHelper::merge_column_and_null_column(std::move(data_result), std::move(null_result));
            } else {
                return NullableColumn::create(data_result, std::move(null_result));
            }
        }

        const ColumnPtr& data1 = FunctionHelper::get_data_column_of_nullable(v1);
        const ColumnPtr& data2 = FunctionHelper::get_data_column_of_nullable(v2);

        ColumnPtr produce_null = PRODUCE_NULL_FN::template evaluate<LType, RType, TYPE_NULL>(data1, data2);

        NullColumn::MutablePtr null_result = ColumnHelper::as_column<NullColumn>(std::move(*produce_null).mutate());
        FunctionHelper::union_produce_nullable_column(v1, v2, &null_result);

        ColumnPtr data_result = FN::template evaluate<LType, RType, ResultType>(data1, data2);
        // for decimal arithmetics, data_column of nullable lhs op data_column of nullable rhs maybe produce a nullable
        // result if result overflows. so we must merge null_column of lhs, null_column of rhs, produce_null generated
        // by PRODUCE_NULL_FN and null_column of result into one NullColumn.
        if constexpr (lt_is_decimal<ResultType>) {
            return FunctionHelper::merge_column_and_null_column(std::move(data_result), std::move(null_result));
        } else {
            return NullableColumn::create(data_result, std::move(null_result));
        }
    }

    template <LogicalType Type>
    static inline ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        return evaluate<Type, Type, Type>(v1, v2);
    }
};

template <typename FN>
class UnpackNotAlignDataAndNullColumnBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1, const NullColumnPtr& n1, const ColumnPtr& v2,
                              const NullColumnPtr& n2) {
        if (v1->size() == v2->size()) {
            return FN::template vector_vector<LType, RType, ResultType>(v1, n1, v2, n2);
        } else if (v2->size() == 1) {
            return FN::template vector_const<LType, RType, ResultType>(v1, n1, v2, n2);
        } else if (v1->size() == 1) {
            return FN::template const_vector<LType, RType, ResultType>(v1, n1, v2, n2);
        } else {
            DCHECK(v1->size() == v2->size());
            LOG(WARNING) << "It's impossible column1 size: " << v1->size() << ", column2 size: " << v2->size();
            return FN::template vector_vector<LType, RType, ResultType>(v1, n1, v2, n2);
        }
    }
};

/**
 * Special for logic predicate
 * @tparam NULL_FN Logic null handle function, will input values and nulls
 * @tparam FN Data handle function, will also input values and nulls. The value under a NULL row is undefined
 *         (producers may leave it uninitialized), so FN must not let it leak into a row the result keeps
 *         non-NULL, e.g. the TRUE side of TRUE OR NULL.
 */
template <typename NULL_FN, typename FN>
class LogicPredicateBaseBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr vector_vector(const ColumnPtr& lv, const NullColumnPtr& ln, const ColumnPtr& rv,
                                   const NullColumnPtr& rn) {
        auto* lvd = ColumnHelper::cast_to_raw<LType>(lv)->immutable_data().data();
        auto* rvd = ColumnHelper::cast_to_raw<RType>(rv)->immutable_data().data();

        auto* lnd = ln->immutable_data().data();
        auto* rnd = rn->immutable_data().data();

        int size = std::min(lv->size(), rv->size());

        auto null_column = NullColumn::create();
        null_column->resize_uninitialized(size);

        auto* nd = null_column->get_data().data();

        for (int i = 0; i < size; ++i) {
            nd[i] = NULL_FN::template apply<RunTimeCppType<LType>, RunTimeCppType<RType>, RunTimeCppType<ResultType>>(
                    lvd[i], lnd[i], rvd[i], rnd[i]);
        }

        auto data_column = RunTimeColumnType<ResultType>::create();
        data_column->resize_uninitialized(size);
        auto* dd = data_column->get_data().data();

        for (int i = 0; i < size; ++i) {
            dd[i] = FN::template apply<RunTimeCppType<LType>, RunTimeCppType<RType>, RunTimeCppType<ResultType>>(
                    lvd[i], lnd[i], rvd[i], rnd[i]);
        }

        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }

    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr const_vector(const ColumnPtr& lv, const NullColumnPtr& ln, const ColumnPtr& rv,
                                  const NullColumnPtr& rn) {
        const auto* lvd = ColumnHelper::cast_to_raw<LType>(lv)->immutable_data().data();
        const auto* rvd = ColumnHelper::cast_to_raw<RType>(rv)->immutable_data().data();

        const auto* lnd = ln->immutable_data().data();
        const auto* rnd = rn->immutable_data().data();

        int size = rv->size();

        auto null_column = NullColumn::create();
        null_column->resize_uninitialized(size);

        auto* nd = null_column->get_data().data();

        for (int i = 0; i < size; ++i) {
            nd[i] = NULL_FN::template apply<RunTimeCppType<LType>, RunTimeCppType<RType>, RunTimeCppType<ResultType>>(
                    lvd[0], lnd[0], rvd[i], rnd[i]);
        }

        auto data_column = RunTimeColumnType<ResultType>::create();
        data_column->resize_uninitialized(size);
        auto* dd = data_column->get_data().data();

        for (int i = 0; i < size; ++i) {
            dd[i] = FN::template apply<RunTimeCppType<LType>, RunTimeCppType<RType>, RunTimeCppType<ResultType>>(
                    lvd[0], lnd[0], rvd[i], rnd[i]);
        }

        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }

    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr vector_const(const ColumnPtr& lv, const NullColumnPtr& ln, const ColumnPtr& rv,
                                  const NullColumnPtr& rn) {
        const auto* lvd = ColumnHelper::cast_to_raw<LType>(lv)->immutable_data().data();
        const auto* rvd = ColumnHelper::cast_to_raw<RType>(rv)->immutable_data().data();

        const auto* lnd = ln->immutable_data().data();
        const auto* rnd = rn->immutable_data().data();

        int size = lv->size();

        auto null_column = NullColumn::create();
        null_column->resize_uninitialized(size);

        auto* nd = null_column->get_data().data();

        for (int i = 0; i < size; ++i) {
            nd[i] = NULL_FN::template apply<RunTimeCppType<LType>, RunTimeCppType<RType>, RunTimeCppType<ResultType>>(
                    lvd[i], lnd[i], rvd[0], rnd[0]);
        }

        auto data_column = RunTimeColumnType<ResultType>::create();
        data_column->resize_uninitialized(size);
        auto* dd = data_column->get_data().data();

        for (int i = 0; i < size; ++i) {
            dd[i] = FN::template apply<RunTimeCppType<LType>, RunTimeCppType<RType>, RunTimeCppType<ResultType>>(
                    lvd[i], lnd[i], rvd[0], rnd[0]);
        }

        return NullableColumn::create(std::move(data_column), std::move(null_column));
    }
};

/**
 * Special implement for NULL handler
 *
 * @tparam CONST_FN for resolve DATA_COLUMN OP DATA_COLUMN
 * @tparam NULLABLE_FN for resolve NULL_COLUMN OP OTHER_COLUMN
 */
template <typename CONST_FN, typename NULLABLE_FN>
class LogicPredicateBinaryFunction {
public:
    template <LogicalType LType, LogicalType RType, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        // const/regular
        if (!v1->is_nullable() && !v2->is_nullable()) {
            return CONST_FN::template evaluate<LType, RType, ResultType>(v1, v2);
        }

        ColumnPtr ld;
        ColumnPtr rd;

        NullColumnPtr ln;
        NullColumnPtr rn;

        if (v1->only_null()) {
            auto p = ColumnHelper::as_raw_column<NullableColumn>(
                    ColumnHelper::as_raw_column<ConstColumn>(v1)->data_column());
            auto ld_mut = RunTimeColumnType<LType>::create();
            ld_mut->append_default();
            ld = std::move(ld_mut);
            ln = p->null_column();
        } else if (v1->is_constant()) {
            ld = ColumnHelper::as_raw_column<ConstColumn>(v1)->data_column();
            ln = NullColumn::create(v1->size(), 0);
        } else if (v1->is_nullable()) {
            auto p = ColumnHelper::as_raw_column<NullableColumn>(v1);
            ld = p->data_column();
            ln = p->null_column();
        } else {
            ld = v1;
            ln = NullColumn::create(v1->size(), 0);
        }

        if (v2->only_null()) {
            auto p = ColumnHelper::as_raw_column<NullableColumn>(
                    ColumnHelper::as_raw_column<ConstColumn>(v2)->data_column());
            auto rd_mut = RunTimeColumnType<LType>::create();
            rd_mut->append_default();
            rd = std::move(rd_mut);
            rn = p->null_column();
        } else if (v2->is_constant()) {
            rd = ColumnHelper::as_raw_column<ConstColumn>(v2)->data_column();
            rn = NullColumn::create(v2->size(), 0);
        } else if (v2->is_nullable()) {
            auto p = ColumnHelper::as_raw_column<NullableColumn>(v2);
            rd = p->data_column();
            rn = p->null_column();
        } else {
            rd = v2;
            rn = NullColumn::create(v2->size(), 0);
        }

        // return must be nullable column
        auto p = NULLABLE_FN::template evaluate<LType, RType, ResultType>(ld, ln, rd, rn);

        // INPUT IS CONSTANT, RETURN CONSTANT
        if (v1->is_constant() && v2->is_constant()) {
            if (p->is_null(0)) {
                return ConstColumn::create(std::move(p), v1->size());
            } else {
                auto np = ColumnHelper::as_raw_column<NullableColumn>(p);
                return ConstColumn::create(std::move(np->data_column()), v1->size());
            }
        } else {
            return p;
        }
    }

    template <LogicalType Type>
    static inline ColumnPtr evaluate(const ColumnPtr& v1, const ColumnPtr& v2) {
        return evaluate<Type, Type, Type>(v1, v2);
    }
};

/**
 * Use for strict binary operations function, usually the result
 * contains (nullable column, data column) , like:
 *
 * Arithmetic operations: +, -, *
 * Bitwise operations: |, &, ^
 * Compare operations: eq, ne, le, lt, ge, gt
 *
 * Can't resolve operations which will produce new nullable column, like '/', '%'
 *
 * @param OP: the operation impl, like NullUnion
 */
template <typename OP>
using VectorizedStrictBinaryFunction = UnionNullableColumnBinaryFunction<UnpackConstColumnBinaryFunction<OP>>;

template <typename OP, typename NULL_OP>
using VectorizedOuputCheckBinaryFunction =
        CheckOutputBinaryFunction<UnionNullableColumnBinaryFunction<UnpackConstColumnBinaryFunction<OP>>, NULL_OP>;

/**
* Use for unstrict binary operations function, usually the result
* contains (nullable column, data column), special for operations which will produce null
*
* Arithmetic operations: /, %
*
* @param PRODUCE_NULL_OP: the produce null operation
* @param OP: the operation impl, like NullUnion
*/
template <typename PRODUCE_NULL_OP, typename OP>
using VectorizedUnstrictBinaryFunction =
        ProduceNullableColumnBinaryFunction<UnpackConstColumnBinaryFunction<PRODUCE_NULL_OP>,
                                            UnpackConstColumnBinaryFunction<OP>>;

/**
 * Use for logic binary operations function, usually the result
 * contains (nullable column, data column), special for operations which will produce null
 *
 * Login operations: and, or
 *
 * @param NULL_OP: the null flag of the result, from values and nulls
 * @param OP: the value of the result when neither side is nullable
 * @param NULLABLE_OP: the value of the result when a side is nullable, from values and nulls
 */
template <typename NULL_OP, typename OP, typename NULLABLE_OP>
using VectorizedLogicPredicateBinaryFunction = LogicPredicateBinaryFunction<
        UnpackConstColumnBinaryFunction<OP>,
        UnpackNotAlignDataAndNullColumnBinaryFunction<LogicPredicateBaseBinaryFunction<NULL_OP, NULLABLE_OP>>>;

/**
 * Define a binary function use FN(),
 * FN's signature must be a `ResultType FN(LType l, RType r)`
 */
#define DEFINE_BINARY_FUNCTION(NAME, FN)                                 \
    struct NAME {                                                        \
        template <typename LType, typename RType, typename ResultType>   \
        static inline ResultType apply(const LType& l, const RType& r) { \
            return FN(l, r);                                             \
        }                                                                \
    };

/**
* Define a binary function and must be implement by yourself.
*/
#define DEFINE_BINARY_FUNCTION_WITH_IMPL(NAME, L_VALUE, R_VALUE)        \
    struct NAME {                                                       \
        template <typename LType, typename RType, typename ResultType>  \
        static inline ResultType apply(const LType& l, const RType& r); \
    };                                                                  \
                                                                        \
    template <typename LType, typename RType, typename ResultType>      \
    ResultType NAME::apply(const LType& L_VALUE, const RType& R_VALUE)

/**
* Define a logic null handler binary function and must be implement by yourself.
*/
#define DEFINE_LOGIC_NULL_BINARY_FUNCTION_WITH_IMPL(NAME, L_VALUE, L_NULL, R_VALUE, R_NULL)           \
    struct NAME {                                                                                     \
        template <typename LType, typename RType, typename ResultType>                                \
        static inline uint8_t apply(const LType& l_value, const uint8_t l_null, const RType& r_value, \
                                    const uint8_t r_null);                                            \
    };                                                                                                \
                                                                                                      \
    template <typename LType, typename RType, typename ResultType>                                    \
    uint8_t NAME::apply(const LType& L_VALUE, const uint8_t L_NULL, const RType& R_VALUE, const uint8_t R_NULL)

} // namespace starrocks
