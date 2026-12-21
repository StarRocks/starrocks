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

#include "exprs/arithmetic_expr.h"

#include <optional>

#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/arithmetic_operation.h"
#include "exprs/binary_function.h"
#include "exprs/decimal_binary_function.h"
#include "exprs/decimal_cast_expr.h"
#include "exprs/int_div_by_const.h"
#include "exprs/overflow.h"
#include "exprs/unary_function.h"
#include "gutil/casts.h"
#include "runtime/runtime_state.h"
#include "types/decimalv2_value.h"
#include "types/logical_type.h"

#ifdef STARROCKS_JIT_ENABLE
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Value.h>

#include "exprs/jit/expr_jit_codegen.h"
#include "exprs/jit/ir_helper.h"
#endif

namespace starrocks {

#define DEFINE_CLASS_CONSTRUCTOR(CLASS_NAME)          \
    CLASS_NAME(const TExprNode& node) : Expr(node) {} \
    virtual ~CLASS_NAME() {}                          \
                                                      \
    virtual Expr* clone(ObjectPool* pool) const override { return pool->add(new CLASS_NAME(*this)); }

// Check if there exists a row where divisor is zero and dividend is not null.
// When error_for_division_by_zero is set, we report error only for such rows (consistent with FE: NULL/0 -> NULL).
template <LogicalType Type>
bool divisor_contains_zero(const ColumnPtr& dividend, const ColumnPtr& divisor) {
    if (dividend->only_null() || divisor->only_null() || divisor->empty()) {
        return false;
    }

    const Column* divisor_data_col = ColumnHelper::get_data_column(divisor.get());
    const auto* divisor_data = ColumnHelper::template cast_to_raw<Type>(divisor_data_col);
    const auto* divisor_values = divisor_data->get_data().data();

    const auto num_rows = divisor->size();

    constexpr auto zero = RunTimeCppType<Type>{};
    for (size_t i = 0; i < num_rows; i++) {
        // Skip rows where divisor is NULL.
        if (divisor->is_null(i)) {
            continue;
        }
        // Skip rows where dividend is NULL (NULL / 0 -> NULL, no error).
        if (dividend->is_null(i)) {
            continue;
        }
        // For const columns, logical row i maps to physical row 0.
        const size_t data_row = divisor->is_constant() ? 0 : i;
        if (divisor_values[data_row] == zero) {
            return true;
        }
    }
    return false;
}

[[maybe_unused]] static std::optional<LogicalType> eliminate_trivial_cast_for_decimal_mul(const Expr* e) {
    DIAGNOSTIC_PUSH
#if defined(__GNUC__) && !defined(__clang__)
    DIAGNOSTIC_IGNORE("-Wmaybe-uninitialized")
#endif
    if (!e->is_cast_expr()) {
        return {};
    }
    const auto* e_child = e->get_child(0);
    const auto& e_type = e->type();
    const auto& e_child_type = e_child->type();
    if (e_type.is_decimalv3_type() && e_child_type.is_decimalv3_type() && e_type.scale == e_child_type.scale) {
        return {e_child->type().type};
    } else {
        return {};
    }
    DIAGNOSTIC_POP
}

template <LogicalType Type, typename OP>
#ifdef STARROCKS_JIT_ENABLE
class VectorizedArithmeticExpr final : public Expr,
                                       public JITCodegenNode
#else
class VectorizedArithmeticExpr final : public Expr
#endif
{
public:
    DEFINE_CLASS_CONSTRUCTOR(VectorizedArithmeticExpr);

    StatusOr<ColumnPtr> evaluate_decimal_fast_mul(ExprContext* context, Chunk* chunk) {
        auto lhs_lt_opt = eliminate_trivial_cast_for_decimal_mul(_children[0]);
        auto rhs_lt_opt = eliminate_trivial_cast_for_decimal_mul(_children[1]);
        if (lhs_lt_opt.has_value() && rhs_lt_opt.has_value()) {
            auto lhs_pt = lhs_lt_opt.value();
            auto rhs_pt = rhs_lt_opt.value();
            if (lhs_pt == TYPE_DECIMAL64 && rhs_pt == TYPE_DECIMAL64 && Type == TYPE_DECIMAL128) {
                ASSIGN_OR_RETURN(auto l, _children[0]->get_child(0)->evaluate_checked(context, chunk));
                ASSIGN_OR_RETURN(auto r, _children[1]->get_child(0)->evaluate_checked(context, chunk));
                return VectorizedStrictDecimalBinaryFunction<MulOp64x64_128, OverflowMode::IGNORE>::template evaluate<
                        TYPE_DECIMAL64, TYPE_DECIMAL64, Type>(l, r);
            }
            if (lhs_pt == TYPE_DECIMAL32 && rhs_pt == TYPE_DECIMAL64 && Type == TYPE_DECIMAL128) {
                ASSIGN_OR_RETURN(auto l, _children[0]->get_child(0)->evaluate_checked(context, chunk));
                ASSIGN_OR_RETURN(auto r, _children[1]->get_child(0)->evaluate_checked(context, chunk));
                return VectorizedStrictDecimalBinaryFunction<MulOp32x64_128, OverflowMode::IGNORE>::template evaluate<
                        TYPE_DECIMAL32, TYPE_DECIMAL64, Type>(l, r);
            }
            if (lhs_pt == TYPE_DECIMAL64 && rhs_pt == TYPE_DECIMAL32 && Type == TYPE_DECIMAL128) {
                ASSIGN_OR_RETURN(auto l, _children[0]->get_child(0)->evaluate_checked(context, chunk));
                ASSIGN_OR_RETURN(auto r, _children[1]->get_child(0)->evaluate_checked(context, chunk));
                return VectorizedStrictDecimalBinaryFunction<MulOp32x64_128, OverflowMode::IGNORE>::template evaluate<
                        TYPE_DECIMAL32, TYPE_DECIMAL64, Type>(r, l);
            }
            if (lhs_pt == TYPE_DECIMAL32 && rhs_pt == TYPE_DECIMAL32 && Type == TYPE_DECIMAL128) {
                ASSIGN_OR_RETURN(auto l, _children[0]->get_child(0)->evaluate_checked(context, chunk));
                ASSIGN_OR_RETURN(auto r, _children[1]->get_child(0)->evaluate_checked(context, chunk));
                return VectorizedStrictDecimalBinaryFunction<MulOp32x32_128, OverflowMode::IGNORE>::template evaluate<
                        TYPE_DECIMAL32, TYPE_DECIMAL32, Type>(r, l);
            }
        }
        return nullptr;
    }

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override {
#if defined(__x86_64__) && defined(__GNUC__)
        if constexpr (is_mul_op<OP> && lt_is_decimal<Type>) {
            ASSIGN_OR_RETURN(auto opt_result, evaluate_decimal_fast_mul(context, ptr));
            if (opt_result != nullptr) {
                return opt_result;
            }
        }
#endif
        ASSIGN_OR_RETURN(auto l, _children[0]->evaluate_checked(context, ptr));
        ASSIGN_OR_RETURN(auto r, _children[1]->evaluate_checked(context, ptr));
        if constexpr (lt_is_decimal<Type>) {
            // Enable overflow checking in decimal arithmetic
            if (context != nullptr && context->error_if_overflow()) {
                return VectorizedStrictDecimalBinaryFunction<OP, OverflowMode::REPORT_ERROR>::template evaluate<Type>(
                        l, r);
            } else {
                return VectorizedStrictDecimalBinaryFunction<OP, OverflowMode::OUTPUT_NULL>::template evaluate<Type>(l,
                                                                                                                     r);
            }
        } else {
            using ArithmeticOp = ArithmeticBinaryOperator<OP, Type>;
            return VectorizedStrictBinaryFunction<ArithmeticOp>::template evaluate<Type>(l, r);
        }
    }
#ifdef STARROCKS_JIT_ENABLE

    bool is_compilable(RuntimeState* state) const override {
        return state->can_jit_expr(CompilableExprType::ARITHMETIC) && IRHelper::support_jit(Type);
    }

    std::string jit_func_name_impl(RuntimeState* state) const override {
        return "{" + ExprJITCodegen::func_name(_children[0], state) + get_op_name<OP>() +
               ExprJITCodegen::func_name(_children[1], state) + "}" + (is_constant() ? "c:" : "") +
               (is_nullable() ? "n:" : "") + type().debug_string();
    }

    StatusOr<LLVMDatum> generate_ir_impl(ExprContext* context, JITContext* jit_ctx) override {
        std::vector<LLVMDatum> datums(2);
        ASSIGN_OR_RETURN(datums[0], ExprJITCodegen::generate_ir(context, _children[0], jit_ctx))
        ASSIGN_OR_RETURN(datums[1], ExprJITCodegen::generate_ir(context, _children[1], jit_ctx))

        if constexpr (lt_is_decimal<Type>) {
            // TODO(yueyang): Implement decimal arithmetic in LLVM IR.
            return Status::NotSupported("JIT of decimal arithmetic not support");
        } else {
            using ArithmeticOp = ArithmeticBinaryOperator<OP, Type>;
            using CppType = RunTimeCppType<Type>;
            return ArithmeticOp::template generate_ir<CppType>(context, jit_ctx->module, jit_ctx->builder, datums);
        }
    }
#endif

    std::string debug_string() const override {
        std::stringstream out;
        auto expr_debug_string = Expr::debug_string();
        out << "VectorizedArithmeticExpr [" << get_op_name<OP>() << "](lhs=" << _children[0]->type().debug_string()
            << ", rhs=" << _children[1]->type().debug_string() << ", result=" << this->type().debug_string()
            << ", lhs_is_constant=" << _children[0]->is_constant()
            << ", rhs_is_constant=" << _children[1]->is_constant() << ", expr (" << expr_debug_string << ") )";
        return out.str();
    }
};

template <LogicalType Type, typename Op>
#ifdef STARROCKS_JIT_ENABLE
class VectorizedDivArithmeticExpr final : public Expr,
                                          public JITCodegenNode
#else
class VectorizedDivArithmeticExpr final : public Expr
#endif
{
public:
    DEFINE_CLASS_CONSTRUCTOR(VectorizedDivArithmeticExpr);
    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override {
        if constexpr (is_intdiv_op<Op> && lt_is_bigint<Type>) {
#define EVALUATE_CHECKED_OVERFLOW(Mode)                                                   \
    using CastFunction = VectorizedDecimalCastFunction<DecimalTo, Mode>;                  \
    switch (_children[0]->type().type) {                                                  \
    case TYPE_DECIMAL32: {                                                                \
        ASSIGN_OR_RETURN(auto column, evaluate_internal<TYPE_DECIMAL32>(context, ptr));   \
        return CastFunction::evaluate<TYPE_DECIMAL32, LogicalType::TYPE_BIGINT>(column);  \
    }                                                                                     \
    case TYPE_DECIMAL64: {                                                                \
        ASSIGN_OR_RETURN(auto column, evaluate_internal<TYPE_DECIMAL64>(context, ptr));   \
        return CastFunction::evaluate<TYPE_DECIMAL64, LogicalType::TYPE_BIGINT>(column);  \
    }                                                                                     \
    case TYPE_DECIMAL128: {                                                               \
        ASSIGN_OR_RETURN(auto column, evaluate_internal<TYPE_DECIMAL128>(context, ptr));  \
        return CastFunction::evaluate<TYPE_DECIMAL128, LogicalType::TYPE_BIGINT>(column); \
    }                                                                                     \
    case TYPE_DECIMAL256: {                                                               \
        ASSIGN_OR_RETURN(auto column, evaluate_internal<TYPE_DECIMAL256>(context, ptr));  \
        return CastFunction::evaluate<TYPE_DECIMAL256, LogicalType::TYPE_BIGINT>(column); \
    }                                                                                     \
    default:                                                                              \
        return evaluate_internal<Type>(context, ptr);                                     \
    }

            if (context != nullptr && context->error_if_overflow()) {
                EVALUATE_CHECKED_OVERFLOW(OverflowMode::REPORT_ERROR);
            } else {
                EVALUATE_CHECKED_OVERFLOW(OverflowMode::OUTPUT_NULL);
            }
#undef EVALUATE_CHECKED_OVERFLOW
        } else {
            return evaluate_internal<Type>(context, ptr);
        }
    }

#ifdef STARROCKS_JIT_ENABLE

    bool is_compilable(RuntimeState* state) const override {
        // When error_for_division_by_zero is set, we must use the non-JIT path which checks divisor for zero.
        // JIT-generated code does not include this check.
        if (state->error_for_division_by_zero()) {
            return false;
        }
        // The generated code computes in Type and reads both operands as Type. INT_DIVIDE over DECIMAL operands
        // (int_col DIV decimal_col) has a BIGINT Type but DECIMAL children, which evaluate_checked divides as
        // decimals and casts to BIGINT; compiled, the decimal values were divided as BIGINT (wrong results) and for
        // DECIMAL128 operands the code wrote past the BIGINT result column and corrupted the heap.
        if (_children[0]->type().type != Type || _children[1]->type().type != Type) {
            return false;
        }
        return state->can_jit_expr(CompilableExprType::DIV) && Type != TYPE_LARGEINT && IRHelper::support_jit(Type);
    }

    JitScore compute_jit_score(RuntimeState* state) const override {
        JitScore jit_score = {0, 0};
        if (!is_compilable(state)) {
            return jit_score;
        }
        for (auto child : _children) {
            auto tmp = child->compute_jit_score(state);
            jit_score.score += tmp.score;
            jit_score.num += tmp.num;
        }
        jit_score.num++;
        jit_score.score += (is_float_type(Type) || _children[0]->is_constant() || _children[1]->is_constant());
        return jit_score;
    }

    std::string jit_func_name_impl(RuntimeState* state) const override {
        return "{" + ExprJITCodegen::func_name(_children[0], state) + "/" +
               ExprJITCodegen::func_name(_children[1], state) + "}" + (is_constant() ? "c:" : "") +
               (is_nullable() ? "n:" : "") + type().debug_string();
    }

    StatusOr<LLVMDatum> generate_ir_impl(ExprContext* context, JITContext* jit_ctx) override {
        std::vector<LLVMDatum> datums(2);
        ASSIGN_OR_RETURN(datums[0], ExprJITCodegen::generate_ir(context, _children[0], jit_ctx))
        ASSIGN_OR_RETURN(datums[1], ExprJITCodegen::generate_ir(context, _children[1], jit_ctx))

        if constexpr (lt_is_decimal<Type>) {
            // TODO(yueyang): Implement decimal arithmetic in LLVM IR.
            return Status::NotSupported("JIT of decimal arithmetic not support");
        } else {
            using ArithmeticOp = ArithmeticBinaryOperator<DivOp, Type>;
            using CppType = RunTimeCppType<Type>;
            return ArithmeticOp::template generate_ir<CppType>(context, jit_ctx->module, jit_ctx->builder, datums);
        }
    }
#endif

    std::string debug_string() const override {
        std::stringstream out;
        auto expr_debug_string = Expr::debug_string();
        out << "VectorizedDivArithmeticExpr ("
            << "lhs=" << _children[0]->type().debug_string() << ", rhs=" << _children[1]->type().debug_string()
            << ", result=" << this->type().debug_string() << ", lhs_is_constant=" << _children[0]->is_constant()
            << ", rhs_is_constant=" << _children[1]->is_constant() << ", expr (" << expr_debug_string << ") )";
        return out.str();
    }

private:
    template <LogicalType LType>
    StatusOr<ColumnPtr> evaluate_internal(ExprContext* context, Chunk* ptr) {
        ASSIGN_OR_RETURN(auto l, _children[0]->evaluate_checked(context, ptr));
        ASSIGN_OR_RETURN(auto r, _children[1]->evaluate_checked(context, ptr));
        if (context != nullptr && context->error_for_division_by_zero() && divisor_contains_zero<LType>(l, r)) {
            return Status::InvalidArgument("Division by zero");
        }
        if constexpr (lt_is_decimal<LType>) {
            if (context != nullptr && context->error_if_overflow()) {
                using VectorizedDiv = VectorizedUnstrictDecimalBinaryFunction<LType, DivOp, OverflowMode::REPORT_ERROR>;
                return VectorizedDiv::template evaluate<LType>(l, r);
            } else {
                using VectorizedDiv = VectorizedUnstrictDecimalBinaryFunction<LType, DivOp, OverflowMode::OUTPUT_NULL>;
                return VectorizedDiv::template evaluate<LType>(l, r);
            }
        } else {
            if (auto quotient = int_div_mod_by_const<LType, false>(l, r); quotient != nullptr) {
                return quotient;
            }
            using RightZeroCheck = ArithmeticRightZeroCheck<LType>;
            using ArithmeticDiv = ArithmeticBinaryOperator<DivOp, LType>;
            using VectorizedDiv = VectorizedUnstrictBinaryFunction<RightZeroCheck, ArithmeticDiv>;
            return VectorizedDiv::template evaluate<LType>(l, r);
        }
    }
};

template <LogicalType Type>
#ifdef STARROCKS_JIT_ENABLE
class VectorizedModArithmeticExpr final : public Expr,
                                          public JITCodegenNode
#else
class VectorizedModArithmeticExpr final : public Expr
#endif
{
public:
    DEFINE_CLASS_CONSTRUCTOR(VectorizedModArithmeticExpr);
    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override {
        ASSIGN_OR_RETURN(auto l, _children[0]->evaluate_checked(context, ptr));
        ASSIGN_OR_RETURN(auto r, _children[1]->evaluate_checked(context, ptr));
        if (context != nullptr && context->error_for_division_by_zero() && divisor_contains_zero<Type>(l, r)) {
            return Status::InvalidArgument("Division by zero");
        }
        if constexpr (lt_is_decimal<Type>) {
            if (context != nullptr && context->error_if_overflow()) {
                using VectorizedDiv = VectorizedUnstrictDecimalBinaryFunction<Type, ModOp, OverflowMode::REPORT_ERROR>;
                return VectorizedDiv::template evaluate<Type>(l, r);
            } else {
                using VectorizedDiv = VectorizedUnstrictDecimalBinaryFunction<Type, ModOp, OverflowMode::OUTPUT_NULL>;
                return VectorizedDiv::template evaluate<Type>(l, r);
            }
        } else {
            if (auto remainder = int_div_mod_by_const<Type, true>(l, r); remainder != nullptr) {
                return remainder;
            }
            using RightZeroCheck = ArithmeticRightZeroCheck<Type>;
            using ArithmeticMod = ArithmeticBinaryOperator<ModOp, Type>;
            using VectorizedMod = VectorizedUnstrictBinaryFunction<RightZeroCheck, ArithmeticMod>;
            return VectorizedMod::template evaluate<Type>(l, r);
        }
    }
#ifdef STARROCKS_JIT_ENABLE

    bool is_compilable(RuntimeState* state) const override {
        // When error_for_division_by_zero is set, we must use the non-JIT path which checks divisor for zero.
        // JIT-generated code does not include this check.
        if (state->error_for_division_by_zero()) {
            return false;
        }
        return state->can_jit_expr(CompilableExprType::MOD) && Type != TYPE_LARGEINT && IRHelper::support_jit(Type);
    }

    JitScore compute_jit_score(RuntimeState* state) const override {
        JitScore jit_score = {0, 0};
        if (!is_compilable(state)) {
            return jit_score;
        }
        for (auto child : _children) {
            auto tmp = child->compute_jit_score(state);
            jit_score.score += tmp.score;
            jit_score.num += tmp.num;
        }
        jit_score.num++;
        jit_score.score += (is_float_type(Type) || _children[0]->is_constant() || _children[1]->is_constant());
        return jit_score;
    }

    std::string jit_func_name_impl(RuntimeState* state) const override {
        return "{" + ExprJITCodegen::func_name(_children[0], state) + "%" +
               ExprJITCodegen::func_name(_children[1], state) + "}" + (is_constant() ? "c:" : "") +
               (is_nullable() ? "n:" : "") + type().debug_string();
    }

    StatusOr<LLVMDatum> generate_ir_impl(ExprContext* context, JITContext* jit_ctx) override {
        std::vector<LLVMDatum> datums(2);
        ASSIGN_OR_RETURN(datums[0], ExprJITCodegen::generate_ir(context, _children[0], jit_ctx))
        ASSIGN_OR_RETURN(datums[1], ExprJITCodegen::generate_ir(context, _children[1], jit_ctx))

        if constexpr (lt_is_decimal<Type>) {
            // TODO(yueyang): Implement decimal arithmetic in LLVM IR.
            return Status::NotSupported("JIT of decimal arithmetic not support");
        } else {
            using ArithmeticOp = ArithmeticBinaryOperator<ModOp, Type>;
            using CppType = RunTimeCppType<Type>;
            return ArithmeticOp::template generate_ir<CppType>(context, jit_ctx->module, jit_ctx->builder, datums);
        }
    }
#endif

    std::string debug_string() const override {
        std::stringstream out;
        auto expr_debug_string = Expr::debug_string();
        out << "VectorizedModArithmeticExpr ("
            << "lhs=" << _children[0]->type().debug_string() << ", rhs=" << _children[1]->type().debug_string()
            << ", result=" << this->type().debug_string() << ", lhs_is_constant=" << _children[0]->is_constant()
            << ", rhs_is_constant=" << _children[1]->is_constant() << ", expr (" << expr_debug_string << ") )";
        return out.str();
    }
};

template <LogicalType Type>
#ifdef STARROCKS_JIT_ENABLE
class VectorizedBitNotArithmeticExpr final : public Expr,
                                             public JITCodegenNode
#else
class VectorizedBitNotArithmeticExpr final : public Expr
#endif
{
public:
    DEFINE_CLASS_CONSTRUCTOR(VectorizedBitNotArithmeticExpr);
    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override {
        ASSIGN_OR_RETURN(auto l, _children[0]->evaluate_checked(context, ptr));
        using ArithmeticBitNot = ArithmeticUnaryOperator<BitNotOp, Type>;
        return VectorizedStrictUnaryFunction<ArithmeticBitNot>::template evaluate<Type>(l);
    }
#ifdef STARROCKS_JIT_ENABLE

    bool is_compilable(RuntimeState* state) const override {
        return state->can_jit_expr(CompilableExprType::ARITHMETIC) && IRHelper::support_jit(Type);
    }

    JitScore compute_jit_score(RuntimeState* state) const override {
        JitScore jit_score = {0, 0};
        if (!is_compilable(state)) {
            return jit_score;
        }
        for (auto child : _children) {
            auto tmp = child->compute_jit_score(state);
            jit_score.score += tmp.score;
            jit_score.num += tmp.num;
        }
        jit_score.num++;
        jit_score.score += 0; // no benefit
        return jit_score;
    }

    std::string jit_func_name_impl(RuntimeState* state) const override {
        return "{!" + ExprJITCodegen::func_name(_children[0], state) + "}" + (is_constant() ? "c:" : "") +
               (is_nullable() ? "n:" : "") + type().debug_string();
    }

    StatusOr<LLVMDatum> generate_ir_impl(ExprContext* context, JITContext* jit_ctx) override {
        ASSIGN_OR_RETURN(auto datum, ExprJITCodegen::generate_ir(context, _children[0], jit_ctx))
        using ArithmeticBitNot = ArithmeticUnaryOperator<BitNotOp, Type>;
        datum.value = ArithmeticBitNot::generate_ir(jit_ctx->builder, datum.value);
        return datum;
    }
#endif

    std::string debug_string() const override {
        std::stringstream out;
        auto expr_debug_string = Expr::debug_string();
        out << "VectorizedBitNotArithmeticExpr ("
            << "lhs=" << _children[0]->type().debug_string() << ", result=" << this->type().debug_string()
            << ", lhs_is_constant=" << _children[0]->is_constant() << ", expr (" << expr_debug_string << ") )";
        return out.str();
    }
};

template <LogicalType Type, typename OP>
#ifdef STARROCKS_JIT_ENABLE
class VectorizedBitShiftArithmeticExpr final : public Expr,
                                               public JITCodegenNode
#else
class VectorizedBitShiftArithmeticExpr final : public Expr
#endif
{
public:
    DEFINE_CLASS_CONSTRUCTOR(VectorizedBitShiftArithmeticExpr);
    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override {
        ASSIGN_OR_RETURN(auto l, _children[0]->evaluate_checked(context, ptr));
        ASSIGN_OR_RETURN(auto r, _children[1]->evaluate_checked(context, ptr));

        using ArithmeticOp = ArithmeticBinaryOperator<OP, Type>;
        return VectorizedStrictBinaryFunction<ArithmeticOp>::template evaluate<Type, TYPE_BIGINT, Type>(l, r);
    }

#ifdef STARROCKS_JIT_ENABLE

    bool is_compilable(RuntimeState* state) const override {
        return state->can_jit_expr(CompilableExprType::ARITHMETIC) && IRHelper::support_jit(Type);
    }

    JitScore compute_jit_score(RuntimeState* state) const override {
        JitScore jit_score = {0, 0};
        if (!is_compilable(state)) {
            return jit_score;
        }
        for (auto child : _children) {
            auto tmp = child->compute_jit_score(state);
            jit_score.score += tmp.score;
            jit_score.num += tmp.num;
        }
        jit_score.num++;
        jit_score.score += 0; // no benefit
        return jit_score;
    }

    std::string jit_func_name_impl(RuntimeState* state) const override {
        return "{" + ExprJITCodegen::func_name(_children[0], state) + get_op_name<OP>() +
               ExprJITCodegen::func_name(_children[1], state) + "}" + (is_constant() ? "c:" : "") +
               (is_nullable() ? "n:" : "") + type().debug_string();
    }

    StatusOr<LLVMDatum> generate_ir_impl(ExprContext* context, JITContext* jit_ctx) override {
        std::vector<LLVMDatum> datums(2);
        ASSIGN_OR_RETURN(datums[0], ExprJITCodegen::generate_ir(context, _children[0], jit_ctx))
        ASSIGN_OR_RETURN(datums[1], ExprJITCodegen::generate_ir(context, _children[1], jit_ctx))

        using ArithmeticOp = ArithmeticBinaryOperator<OP, Type>;
        using CppType = RunTimeCppType<Type>;
        // TODO(Yueyang): handle TYPE_BIGINT.
        return ArithmeticOp::template generate_ir<CppType, RunTimeCppType<TYPE_BIGINT>, CppType>(
                context, jit_ctx->module, jit_ctx->builder, datums);
    }
#endif

    std::string debug_string() const override {
        std::stringstream out;
        auto expr_debug_string = Expr::debug_string();
        out << "VectorizedBitShiftArithmeticExpr ("
            << "lhs=" << _children[0]->type().debug_string() << ", rhs=" << _children[1]->type().debug_string()
            << ", result=" << this->type().debug_string() << ", lhs_is_constant=" << _children[0]->is_constant()
            << ", rhs_is_constant=" << _children[1]->is_constant() << ", expr (" << expr_debug_string << ") )";
        return out.str();
    }
};

#undef DEFINE_CLASS_CONSTRUCTOR

#define CASE_TYPE(TYPE, OP) \
    case TYPE: {            \
        CASE_FN(TYPE, OP);  \
    }

#define CASE_INT_TYPE(OP)         \
    CASE_TYPE(TYPE_TINYINT, OP);  \
    CASE_TYPE(TYPE_SMALLINT, OP); \
    CASE_TYPE(TYPE_INT, OP);      \
    CASE_TYPE(TYPE_BIGINT, OP);   \
    CASE_TYPE(TYPE_LARGEINT, OP);

#define CASE_FLOAT_TYPE(OP)    \
    CASE_TYPE(TYPE_FLOAT, OP); \
    CASE_TYPE(TYPE_DOUBLE, OP);

#define CASE_DECIMAL_TYPE(OP) CASE_TYPE(TYPE_DECIMALV2, OP);

#define CASE_DECIMAL_V3_TYPE(OP)   \
    CASE_TYPE(TYPE_DECIMAL32, OP)  \
    CASE_TYPE(TYPE_DECIMAL64, OP)  \
    CASE_TYPE(TYPE_DECIMAL128, OP) \
    CASE_TYPE(TYPE_DECIMAL256, OP)

#define SWITCH_INT_TYPE(OP)                                                   \
    switch (resultType) {                                                     \
        CASE_INT_TYPE(OP);                                                    \
    default:                                                                  \
        LOG(WARNING) << "vectorized engine not support type: " << resultType; \
        return nullptr;                                                       \
    }

#define SWITCH_NUMBER_TYPE(OP)                                                \
    switch (resultType) {                                                     \
        CASE_INT_TYPE(OP);                                                    \
        CASE_FLOAT_TYPE(OP);                                                  \
    default:                                                                  \
        LOG(WARNING) << "vectorized engine not support type: " << resultType; \
        return nullptr;                                                       \
    }

#define SWITCH_ALL_TYPE(OP)                                                   \
    switch (resultType) {                                                     \
        CASE_INT_TYPE(OP);                                                    \
        CASE_FLOAT_TYPE(OP);                                                  \
        CASE_DECIMAL_TYPE(OP);                                                \
        CASE_DECIMAL_V3_TYPE(OP);                                             \
    default:                                                                  \
        LOG(WARNING) << "vectorized engine not support type: " << resultType; \
        return nullptr;                                                       \
    }

Expr* VectorizedArithmeticExprFactory::from_thrift(const starrocks::TExprNode& node) {
    LogicalType resultType = TypeDescriptor::from_thrift(node.type).type;
    switch (node.opcode) {
#define CASE_FN(TYPE, OP) return new VectorizedArithmeticExpr<TYPE, OP>(node);
    case TExprOpcode::ADD:
        SWITCH_ALL_TYPE(AddOp);
    case TExprOpcode::SUBTRACT:
        SWITCH_ALL_TYPE(SubOp);
    case TExprOpcode::MULTIPLY:
        SWITCH_ALL_TYPE(MulOp);
    case TExprOpcode::BITAND:
        SWITCH_INT_TYPE(BitAndOp);
    case TExprOpcode::BITOR:
        SWITCH_INT_TYPE(BitOrOp);
    case TExprOpcode::BITXOR:
        SWITCH_INT_TYPE(BitXorOp);
#undef CASE_FN

#define CASE_FN(TYPE, OP) return new VectorizedDivArithmeticExpr<TYPE, OP>(node);
    case TExprOpcode::DIVIDE:
        SWITCH_ALL_TYPE(DivOp)
    case TExprOpcode::INT_DIVIDE:
        SWITCH_ALL_TYPE(IntDivOp)
#undef CASE_FN

#define CASE_FN(TYPE, OP) return new VectorizedModArithmeticExpr<TYPE>(node);
    case TExprOpcode::MOD:
        SWITCH_ALL_TYPE(TYPE_NULL);
#undef CASE_FN

#define CASE_FN(TYPE, OP) return new VectorizedBitNotArithmeticExpr<TYPE>(node);
    case TExprOpcode::BITNOT:
        SWITCH_INT_TYPE(TYPE_NULL);
#undef CASE_FN

#define CASE_FN(TYPE, OP) return new VectorizedBitShiftArithmeticExpr<TYPE, OP>(node);
    case TExprOpcode::BIT_SHIFT_LEFT:
        SWITCH_INT_TYPE(BitShiftLeftOp);
    case TExprOpcode::BIT_SHIFT_RIGHT:
        SWITCH_INT_TYPE(BitShiftRightOp);
    case TExprOpcode::BIT_SHIFT_RIGHT_LOGICAL:
        SWITCH_INT_TYPE(BitShiftRightLogicalOp);
#undef CASE_FN

    default:
        LOG(WARNING) << "vectorized engine not support arithmetic operation: " << node.opcode;
        return nullptr;
    }
}

#undef CASE_TYPE
#undef CASE_INT_TYPE
#undef CASE_FLOAT_TYPE
#undef CASE_DECIMAL_TYPE
#undef SWITCH_INT_TYPE
#undef SWITCH_NUMBER_TYPE
#undef SWITCH_ALL_TYPE

} // namespace starrocks
