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

#include <algorithm>
#include <cmath>
#include <cstring>
#include <type_traits>

#include "column/column_helper.h"
#include "column/runtime_type_traits.h"
#include "exprs/agg/aggregate.h"
#include "exprs/function_context.h"
#include "types/logical_type.h"

namespace starrocks {

// aditional state for Corelation
struct CorelationAggregateState {
    double m2X{};
    double m2Y{};
};

struct EmptyAggregateState {};

template <bool isCorelation>
struct CovarianceCorelationAggregateState
        : public std::conditional_t<isCorelation, CorelationAggregateState, EmptyAggregateState> {
    // Average value of first column.
    double meanX{};
    // Average value of second column.
    double meanY{};

    double c2{};
    // Items.
    int64_t count{0};
};

template <bool isCorelation>
inline constexpr bool IsVariadicBatchUpdateState<CovarianceCorelationAggregateState<isCorelation>> = true;

// Four doubles; the GCC/Clang vector extension lowers it to AVX2 or NEON, keeping independent partial sums in
// vector lanes, which the auto-vectorizer does not do for floating-point reductions.
typedef double CovarianceLanes __attribute__((vector_size(32)));

// Moments of n >= 1 (x, y) pairs by the corrected two-pass algorithm around the block mean, with the means
// relative to (x0, y0) so they stay small when blocks are merged. With (x0, y0) taken from the input, a constant
// column gives exactly zero (co)variance, as the per-row update does.
template <bool isCorelation>
CovarianceCorelationAggregateState<isCorelation> covariance_block_moments(const double* __restrict xs,
                                                                          const double* __restrict ys, size_t n,
                                                                          double x0, double y0) {
    constexpr size_t kLanes = sizeof(CovarianceLanes) / sizeof(double);
    // Vectors are never passed by value, which would trip -Wpsabi on builds without AVX.
    auto lane_sum = [](const CovarianceLanes& v) { return (v[0] + v[1]) + (v[2] + v[3]); };

    const CovarianceLanes x0s = {x0, x0, x0, x0};
    const CovarianceLanes y0s = {y0, y0, y0, y0};

    CovarianceLanes x_lanes;
    CovarianceLanes y_lanes;
    CovarianceLanes dx_lanes{};
    CovarianceLanes dy_lanes{};
    size_t i = 0;
    for (; i + kLanes <= n; i += kLanes) {
        memcpy(&x_lanes, xs + i, sizeof(x_lanes));
        memcpy(&y_lanes, ys + i, sizeof(y_lanes));
        dx_lanes += x_lanes - x0s;
        dy_lanes += y_lanes - y0s;
    }
    double sum_dx = lane_sum(dx_lanes);
    double sum_dy = lane_sum(dy_lanes);
    for (; i < n; ++i) {
        sum_dx += xs[i] - x0;
        sum_dy += ys[i] - y0;
    }
    const auto count = static_cast<double>(n);
    const double mean_dx = sum_dx / count;
    const double mean_dy = sum_dy / count;

    // Residuals are taken from the absolute mean, not from x - x0, which loses small values when x0 is an outlier.
    const double mean_x = x0 + mean_dx;
    const double mean_y = y0 + mean_dy;
    const CovarianceLanes mean_xs = {mean_x, mean_x, mean_x, mean_x};
    const CovarianceLanes mean_ys = {mean_y, mean_y, mean_y, mean_y};
    CovarianceLanes rx_lanes{};
    CovarianceLanes ry_lanes{};
    CovarianceLanes rxy_lanes{};
    CovarianceLanes rxx_lanes{};
    CovarianceLanes ryy_lanes{};
    for (i = 0; i + kLanes <= n; i += kLanes) {
        memcpy(&x_lanes, xs + i, sizeof(x_lanes));
        memcpy(&y_lanes, ys + i, sizeof(y_lanes));
        const CovarianceLanes rx = x_lanes - mean_xs;
        const CovarianceLanes ry = y_lanes - mean_ys;
        rx_lanes += rx;
        ry_lanes += ry;
        rxy_lanes += rx * ry;
        if constexpr (isCorelation) {
            rxx_lanes += rx * rx;
            ryy_lanes += ry * ry;
        }
    }
    double sum_rx = lane_sum(rx_lanes);
    double sum_ry = lane_sum(ry_lanes);
    double sum_rxy = lane_sum(rxy_lanes);
    double sum_rxx = lane_sum(rxx_lanes);
    double sum_ryy = lane_sum(ryy_lanes);
    for (; i < n; ++i) {
        const double rx = xs[i] - mean_x;
        const double ry = ys[i] - mean_y;
        sum_rx += rx;
        sum_ry += ry;
        sum_rxy += rx * ry;
        sum_rxx += rx * rx;
        sum_ryy += ry * ry;
    }

    CovarianceCorelationAggregateState<isCorelation> moments;
    moments.meanX = (mean_x - x0) + sum_rx / count;
    moments.meanY = (mean_y - y0) + sum_ry / count;
    moments.c2 = sum_rxy - sum_rx * sum_ry / count;
    moments.count = static_cast<int64_t>(n);
    if constexpr (isCorelation) {
        moments.m2X = sum_rxx - sum_rx * sum_rx / count;
        moments.m2Y = sum_ryy - sum_ry * sum_ry / count;
    }
    return moments;
}

// use Welford's online algorithm to calculate covariance, refer to https://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Online
template <LogicalType LT, bool isCorelation, typename T = RunTimeCppType<LT>>
class CorVarianceBaseAggregateFunction
        : public AggregateFunctionBatchHelper<CovarianceCorelationAggregateState<isCorelation>,
                                              CorVarianceBaseAggregateFunction<LT, isCorelation, T>> {
public:
    using InputColumnType = RunTimeColumnType<LT>;
    using InputCppType = T;
    using ResultColumnType = RunTimeColumnType<TYPE_DOUBLE>;
    using State = CovarianceCorelationAggregateState<isCorelation>;

    void reset(FunctionContext* ctx, const Columns& args, AggDataPtr state) const override {
        this->data(state).meanX = {};
        this->data(state).meanY = {};
        this->data(state).c2 = {};
        this->data(state).count = 0;

        if constexpr (isCorelation) {
            this->data(state).m2X = 0;
            this->data(state).m2Y = 0;
        }
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        DCHECK(ctx->get_num_args() == 2);

        // An argument may still be a constant column here: the analyzer only rejects arguments
        // that are already constant in the AST, but the optimizer can fold one into a literal
        // afterwards (e.g. `covar_samp(a, b)` over an inlined one-row subquery), and the
        // aggregator keeps constant arguments other than the first one packed as ConstColumn.
        // GetContainer unwraps const/nullable wrappers and picks the right row index.
        this->data(state).count += 1;

        double oldMeanX = this->data(state).meanX;
        InputCppType rowX = GetContainer<LT>::get_data(columns[0], row_num);

        double oldMeanY = this->data(state).meanY;
        InputCppType rowY = GetContainer<LT>::get_data(columns[1], row_num);

        double newMeanX = (oldMeanX + (rowX - oldMeanX) / this->data(state).count);
        double newMeanY = (oldMeanY + (rowY - oldMeanY) / this->data(state).count);

        this->data(state).c2 = this->data(state).c2 + (rowX - oldMeanX) * (rowY - newMeanY);

        this->data(state).meanX = newMeanX;
        this->data(state).meanY = newMeanY;

        if constexpr (isCorelation) {
            this->data(state).m2X += (rowX - oldMeanX) * (rowX - newMeanX);
            this->data(state).m2Y += (rowY - oldMeanY) * (rowY - newMeanY);
        }
    }

    void update_batch_single_state_with_frame(FunctionContext* ctx, AggDataPtr __restrict state, const Column** columns,
                                              int64_t peer_group_start, int64_t peer_group_end, int64_t frame_start,
                                              int64_t frame_end) const override {
        for (size_t i = frame_start; i < frame_end; ++i) {
            update(ctx, columns, state, i);
        }
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        if (chunk_size < kMinBatchRows || columns[0]->is_constant() || columns[1]->is_constant()) {
            for (size_t i = 0; i < chunk_size; ++i) {
                update(ctx, columns, state, i);
            }
            return;
        }
        const auto xs = GetContainer<LT>::get_data(columns[0]);
        const auto ys = GetContainer<LT>::get_data(columns[1]);
        const auto x0 = static_cast<double>(xs[0]);
        const auto y0 = static_cast<double>(ys[0]);
        State chunk_moments;
        for (size_t start = 0; start < chunk_size; start += kBlockRows) {
            const size_t n = std::min(kBlockRows, chunk_size - start);
            if constexpr (std::is_same_v<InputCppType, double>) {
                merge_moments(chunk_moments,
                              covariance_block_moments<isCorelation>(xs.data() + start, ys.data() + start, n, x0, y0));
            } else {
                double x_block[kBlockRows];
                double y_block[kBlockRows];
                for (size_t i = 0; i < n; ++i) {
                    x_block[i] = static_cast<double>(xs[start + i]);
                    y_block[i] = static_cast<double>(ys[start + i]);
                }
                merge_moments(chunk_moments, covariance_block_moments<isCorelation>(x_block, y_block, n, x0, y0));
            }
        }
        if (!is_finite(chunk_moments)) {
            // Inf or NaN input, or an intermediate sum that overflowed: the per-row update gives the old result.
            for (size_t i = 0; i < chunk_size; ++i) {
                update(ctx, columns, state, i);
            }
            return;
        }
        chunk_moments.meanX += x0;
        chunk_moments.meanY += y0;
        merge_moments(this->data(state), chunk_moments);
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        DCHECK(column->is_binary());
        Slice slice = column->get(row_num).get_slice();

        State other;
        other.meanX = *reinterpret_cast<double*>(slice.data);
        other.meanY = *reinterpret_cast<double*>(slice.data + sizeof(double));
        other.c2 = *reinterpret_cast<double*>(slice.data + 2 * sizeof(double));
        other.count = *reinterpret_cast<int64_t*>(slice.data + sizeof(double) * 3);
        if constexpr (isCorelation) {
            other.m2X = *reinterpret_cast<double*>(slice.data + sizeof(double) * 3 + sizeof(int64_t));
            other.m2Y = *reinterpret_cast<double*>(slice.data + sizeof(double) * 3 + sizeof(int64_t) + sizeof(double));
        }
        merge_moments(this->data(state), other);
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        DCHECK(to->is_binary());
        auto* column = down_cast<BinaryColumn*>(to);
        Bytes& bytes = column->get_bytes();

        size_t old_size = bytes.size();
        size_t new_size = old_size + sizeof(double) * 3 + sizeof(int64_t);
        if constexpr (isCorelation) {
            new_size += (sizeof(double) * 2);
        }
        bytes.resize(new_size);

        memcpy(bytes.data() + old_size, &(this->data(state).meanX), sizeof(double));
        memcpy(bytes.data() + old_size + sizeof(double), &(this->data(state).meanY), sizeof(double));
        memcpy(bytes.data() + old_size + sizeof(double) * 2, &(this->data(state).c2), sizeof(double));
        memcpy(bytes.data() + old_size + sizeof(double) * 3, &(this->data(state).count), sizeof(int64_t));

        if constexpr (isCorelation) {
            memcpy(bytes.data() + old_size + sizeof(double) * 3 + sizeof(int64_t), &(this->data(state).m2X),
                   sizeof(double));
            memcpy(bytes.data() + old_size + sizeof(double) * 3 + sizeof(int64_t) + sizeof(double),
                   &(this->data(state).m2Y), sizeof(double));
        }
        column->get_offset().emplace_back(new_size);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        DCHECK(dst->is_binary());
        auto* dst_column = down_cast<BinaryColumn*>(dst.get());
        Bytes& bytes = dst_column->get_bytes();
        size_t old_size = bytes.size();

        size_t one_element_size = sizeof(double) * 3 + sizeof(int64_t);
        if constexpr (isCorelation) {
            one_element_size += (sizeof(double) * 2);
        }
        const size_t final_size = old_size + one_element_size * chunk_size;
        bytes.resize(final_size);
        auto& offsets = dst_column->get_offset();
        offsets.resize(chunk_size + 1);

        // `src` may hold constant columns, see the comment in `update`.
        const bool src0_is_const = src[0]->is_constant();
        const bool src1_is_const = src[1]->is_constant();

        double meanX = {};
        double meanY = {};
        double c2 = 0;

        int64_t count = 1;
        const auto src0_data = GetContainer<LT>::get_data(src[0]);
        const auto src1_data = GetContainer<LT>::get_data(src[1]);
        for (size_t i = 0; i < chunk_size; ++i) {
            meanX = static_cast<double>(src0_data[src0_is_const ? 0 : i]);
            meanY = static_cast<double>(src1_data[src1_is_const ? 0 : i]);
            memcpy(bytes.data() + old_size, &meanX, sizeof(double));
            memcpy(bytes.data() + old_size + sizeof(double), &meanY, sizeof(double));
            memcpy(bytes.data() + old_size + sizeof(double) * 2, &c2, sizeof(double));
            memcpy(bytes.data() + old_size + sizeof(double) * 3, &count, sizeof(int64_t));
            if constexpr (isCorelation) {
                double m2X = 0;
                double m2Y = 0;
                memcpy(bytes.data() + old_size + sizeof(double) * 3 + sizeof(int64_t), &m2X, sizeof(double));
                memcpy(bytes.data() + old_size + sizeof(double) * 3 + sizeof(int64_t) + sizeof(double), &m2Y,
                       sizeof(double));
            }
            old_size += one_element_size;
            offsets.set(i + 1, old_size);
        }
    }

private:
    // Small enough for both input blocks to stay in L1 between the two passes.
    static constexpr size_t kBlockRows = 1024;
    // Below this, setting up the block moments costs more than the per-row updates they replace.
    static constexpr size_t kMinBatchRows = 4;

    static bool is_finite(const State& moments) {
        bool finite = std::isfinite(moments.meanX) && std::isfinite(moments.meanY) && std::isfinite(moments.c2);
        if constexpr (isCorelation) {
            finite = finite && std::isfinite(moments.m2X) && std::isfinite(moments.m2Y);
        }
        return finite;
    }

    // Chan et al.'s formula for combining the moments of two disjoint sets of rows.
    static void merge_moments(State& dst, const State& src) {
        // The correction term below can overflow to Inf, and Inf * 0 is NaN, even when one side is empty.
        if (src.count == 0) {
            return;
        }
        if (dst.count == 0) {
            dst = src;
            return;
        }
        double deltaX = dst.meanX - src.meanX;
        double deltaY = dst.meanY - src.meanY;

        double sum_count = dst.count + src.count;

        double factor_for_mean = (dst.count / sum_count);
        dst.meanX = src.meanX + deltaX * factor_for_mean;
        dst.meanY = src.meanY + deltaY * factor_for_mean;

        double factor = (dst.count * src.count / sum_count);
        dst.c2 = src.c2 + dst.c2 + (deltaX * deltaY) * factor;
        dst.count = sum_count;

        if constexpr (isCorelation) {
            dst.m2X = src.m2X + dst.m2X + (deltaX * deltaX) * factor;
            dst.m2Y = src.m2Y + dst.m2Y + (deltaY * deltaY) * factor;
        }
    }
};

template <LogicalType LT, bool isSample, typename T = RunTimeCppType<LT>>
class CorVarianceAggregateFunction final : public CorVarianceBaseAggregateFunction<LT, false> {
public:
    using InputColumnType = RunTimeColumnType<LT>;
    using InputCppType = T;
    using ResultColumnType = RunTimeColumnType<TYPE_DOUBLE>;

    struct AggNullPred {
        bool operator()(const CovarianceCorelationAggregateState<false>& state) const {
            if constexpr (isSample) {
                return state.count <= 1;
            } else {
                // The non-sample case will return null only when `state.count` is 0, where
                // `NullableAggregateFunctionState::is_null` also true.
                // Therefore, we don't need to check `state.count` here.
                return false;
            }
        }
    };

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        DCHECK(to->is_numeric() || to->is_decimal());

        int64_t count = this->data(state).count;
        if constexpr (isSample) {
            if (count > 1) {
                down_cast<ResultColumnType*>(to)->append(this->data(state).c2 / (count - 1));
            } else {
                down_cast<ResultColumnType*>(to)->append(0);
            }
        } else {
            if (count > 0) {
                down_cast<ResultColumnType*>(to)->append(this->data(state).c2 / count);
            } else {
                down_cast<ResultColumnType*>(to)->append(0);
            }
        }
    }

    void get_values(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* dst, size_t start,
                    size_t end) const override {
        DCHECK_GT(end, start);

        double result;
        int64_t count = this->data(state).count;
        if constexpr (isSample) {
            if (count > 1) {
                result = this->data(state).c2 / (count - 1);
            } else {
                result = 0;
            }
        } else {
            if (count > 0) {
                result = this->data(state).c2 / count;
            } else {
                result = 0;
            }
        }

        auto* column = down_cast<ResultColumnType*>(dst);
        for (size_t i = start; i < end; ++i) {
            column->get_data()[i] = result;
        }
    }

    std::string get_name() const override { return "corvariance"; }
};

template <LogicalType LT, typename T = RunTimeCppType<LT>>
class CorelationAggregateFunction final : public CorVarianceBaseAggregateFunction<LT, true> {
public:
    using InputColumnType = RunTimeColumnType<LT>;
    using InputCppType = T;
    using ResultColumnType = RunTimeColumnType<TYPE_DOUBLE>;

    struct AggNullPred {
        bool operator()(const CovarianceCorelationAggregateState<true>& state) const { return state.count <= 1; }
    };

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        DCHECK(to->is_numeric());

        double result;

        // count < 2 means m2X and m2Y is zero
        if (this->data(state).count < 2) {
            result = std::numeric_limits<double>::max();
        } else {
            result = this->data(state).c2 / sqrt(this->data(state).m2X) / sqrt(this->data(state).m2Y);
        }

        down_cast<ResultColumnType*>(to)->append(result);
    }

    void get_values(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* dst, size_t start,
                    size_t end) const override {
        DCHECK_GT(end, start);

        double result;
        if (this->data(state).count < 2) {
            result = std::numeric_limits<double>::max();
        } else {
            result = this->data(state).c2 / sqrt(this->data(state).m2X) / sqrt(this->data(state).m2Y);
        }

        auto* column = down_cast<ResultColumnType*>(dst);
        for (size_t i = start; i < end; ++i) {
            column->get_data()[i] = result;
        }
    }

    std::string get_name() const override { return "corelation"; }
};

} // namespace starrocks
