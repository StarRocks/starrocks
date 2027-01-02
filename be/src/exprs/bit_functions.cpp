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

#include "exprs/bit_functions.h"

#include "exprs/binary_function.h"
#include "exprs/unary_function.h"

namespace starrocks {

#define VECTORIZED_BIT_BINARY_IMPL(NAME, OP) \
    DEFINE_BINARY_FUNCTION_WITH_IMPL(NAME##Impl, l, r) { return l OP r; }

VECTORIZED_BIT_BINARY_IMPL(bitAnd, &);
VECTORIZED_BIT_BINARY_IMPL(bitOr, |);
VECTORIZED_BIT_BINARY_IMPL(bitXor, ^);

#undef VECTORIZED_BIT_BINARY_IMPL

// The shift count must be in [0, bitwidth(operand)). A negative count or one >= the
// operand's bit width is undefined behavior in C++; on x86 the hardware shift masks
// the count to the operand width and silently returns a wrong result instead of 0.
// Define such out-of-range shifts to return 0. The shift count is a BIGINT (int64_t).
#define VECTORIZED_BIT_SHIFT_IMPL(NAME, OP)                          \
    DEFINE_BINARY_FUNCTION_WITH_IMPL(NAME##Impl, l, r) {             \
        if (r < 0 || r >= static_cast<int64_t>(sizeof(LType) * 8)) { \
            return 0;                                                \
        }                                                            \
        return l OP r;                                               \
    }

VECTORIZED_BIT_SHIFT_IMPL(bitShiftLeft, <<);
VECTORIZED_BIT_SHIFT_IMPL(bitShiftRight, >>);

#undef VECTORIZED_BIT_SHIFT_IMPL

DEFINE_BINARY_FUNCTION_WITH_IMPL(bitShiftRightLogicalImpl, v, shift) {
    if (shift < 0 || shift >= static_cast<int64_t>(sizeof(LType) * 8)) {
        return 0;
    }
    if constexpr (std::is_same_v<LType, int8_t>) {
        return uint8_t(v) >> shift;
    } else if constexpr (std::is_same_v<LType, int16_t>) {
        return uint16_t(v) >> shift;
    } else if constexpr (std::is_same_v<LType, int32_t>) {
        return uint32_t(v) >> shift;
    } else if constexpr (std::is_same_v<LType, int64_t>) {
        return uint64_t(v) >> shift;
    } else if constexpr (std::is_same_v<LType, __int128_t>) {
        return uint128_t(v) >> shift;
    } else {
        return v >> shift;
    }
}

DEFINE_UNARY_FN_WITH_IMPL(bitNotImpl, v) {
    return ~v;
}

// Counts the bits set in the two's complement representation of the argument, so a
// negative value also counts its sign bits: bit_count(-1) == 8 * sizeof(argument).
DEFINE_UNARY_FN_WITH_IMPL(bitCountImpl, v) {
    if constexpr (std::is_same_v<Type, __int128_t>) {
        auto bits = static_cast<uint128_t>(v);
        return static_cast<ResultType>(__builtin_popcountll(static_cast<uint64_t>(bits)) +
                                       __builtin_popcountll(static_cast<uint64_t>(bits >> 64)));
    } else {
        return static_cast<ResultType>(
                __builtin_popcountll(static_cast<uint64_t>(static_cast<std::make_unsigned_t<Type>>(v))));
    }
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitAnd(FunctionContext* context, const Columns& columns) {
    auto& l = VECTORIZED_FN_ARGS(0);
    auto& r = VECTORIZED_FN_ARGS(1);
    return VectorizedStrictBinaryFunction<bitAndImpl>::evaluate<Type>(l, r);
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitOr(FunctionContext* context, const Columns& columns) {
    auto& l = VECTORIZED_FN_ARGS(0);
    auto& r = VECTORIZED_FN_ARGS(1);
    return VectorizedStrictBinaryFunction<bitOrImpl>::evaluate<Type>(l, r);
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitXor(FunctionContext* context, const Columns& columns) {
    auto& l = VECTORIZED_FN_ARGS(0);
    auto& r = VECTORIZED_FN_ARGS(1);
    return VectorizedStrictBinaryFunction<bitXorImpl>::evaluate<Type>(l, r);
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitShiftLeft(FunctionContext* context, const Columns& columns) {
    auto& l = VECTORIZED_FN_ARGS(0);
    auto& r = VECTORIZED_FN_ARGS(1);
    return VectorizedStrictBinaryFunction<bitShiftLeftImpl>::evaluate<Type, TYPE_BIGINT, Type>(l, r);
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitShiftRight(FunctionContext* context, const Columns& columns) {
    auto& l = VECTORIZED_FN_ARGS(0);
    auto& r = VECTORIZED_FN_ARGS(1);
    return VectorizedStrictBinaryFunction<bitShiftRightImpl>::evaluate<Type, TYPE_BIGINT, Type>(l, r);
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitShiftRightLogical(FunctionContext* context, const Columns& columns) {
    auto& l = VECTORIZED_FN_ARGS(0);
    auto& r = VECTORIZED_FN_ARGS(1);
    return VectorizedStrictBinaryFunction<bitShiftRightLogicalImpl>::evaluate<Type, TYPE_BIGINT, Type>(l, r);
}
template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitNot(FunctionContext* context, const Columns& columns) {
    auto& v = VECTORIZED_FN_ARGS(0);
    return VectorizedStrictUnaryFunction<bitNotImpl>::evaluate<Type>(v);
}

template <LogicalType Type>
StatusOr<ColumnPtr> BitFunctions::bitCount(FunctionContext* context, const Columns& columns) {
    auto& v = VECTORIZED_FN_ARGS(0);
    return VectorizedStrictUnaryFunction<bitCountImpl>::evaluate<Type, TYPE_INT>(v);
}

} // namespace starrocks

#include "gen_cpp/opcode/BitFunctions.inc"
