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

#include <gtest/gtest.h>
#include <velocypack/Iterator.h>

#include <cmath>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "testutil/function_utils.h"
#include "types/json_value.h"

namespace starrocks {

namespace {

struct Row {
    std::optional<double> y;
    std::vector<std::optional<double>> x;
    double weight = 1;
};

// Least-squares coefficients from the normal equations, solved in long double with partial pivoting.
// The intercept, when there is one, comes last, as in ols_train.
std::vector<double> reference_coef(const std::vector<Row>& rows, bool use_bias) {
    const size_t k = rows[0].x.size() + use_bias;
    std::vector<std::vector<long double>> a(k, std::vector<long double>(k + 1, 0));
    for (const auto& row : rows) {
        std::vector<long double> x;
        for (const auto& v : row.x) {
            x.push_back(*v);
        }
        if (use_bias) {
            x.push_back(1);
        }
        for (size_t i = 0; i < k; ++i) {
            for (size_t j = 0; j < k; ++j) {
                a[i][j] += row.weight * x[i] * x[j];
            }
            a[i][k] += row.weight * x[i] * *row.y;
        }
    }
    for (size_t col = 0; col < k; ++col) {
        size_t pivot = col;
        for (size_t r = col + 1; r < k; ++r) {
            if (std::fabs(a[r][col]) > std::fabs(a[pivot][col])) {
                pivot = r;
            }
        }
        std::swap(a[col], a[pivot]);
        for (size_t r = 0; r < k; ++r) {
            if (r == col) {
                continue;
            }
            long double factor = a[r][col] / a[col][col];
            for (size_t c = col; c <= k; ++c) {
                a[r][c] -= factor * a[col][c];
            }
        }
    }
    std::vector<double> coef(k);
    for (size_t i = 0; i < k; ++i) {
        coef[i] = static_cast<double>(a[i][k] / a[i][i]);
    }
    return coef;
}

// y = 1.5 + 2 * x1 - 3 * x2 plus a deterministic, non-linear disturbance.
std::vector<Row> make_rows(size_t n) {
    std::vector<Row> rows;
    for (size_t i = 0; i < n; ++i) {
        double x1 = static_cast<double>(i % 17) / 3;
        double x2 = std::cos(static_cast<double>(i)) * 5;
        double y = 1.5 + 2 * x1 - 3 * x2 + std::sin(static_cast<double>(i) * 1.3);
        rows.push_back(Row{y, {x1, x2}, 1});
    }
    return rows;
}

class OlsTest : public testing::Test {
protected:
    void make_context(bool use_weights, size_t num_args) {
        std::vector<TypeDescriptor> args{TypeDescriptor(TYPE_DOUBLE),
                                         TypeDescriptor::create_array_type(TypeDescriptor(TYPE_DOUBLE))};
        if (use_weights) {
            args.emplace_back(TYPE_DOUBLE);
        }
        args.emplace_back(TYPE_BOOLEAN);
        if (args.size() < num_args) {
            args.emplace_back(TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH));
        }
        // XTX_inv and XTX.
        while (args.size() < num_args) {
            args.emplace_back(TYPE_JSON);
        }
        _utils = std::make_unique<FunctionUtils>(nullptr, TypeDescriptor(TYPE_JSON), args);
        _ctx = _utils->get_fn_ctx();
    }

    // The columns of `rows` for a call with the given arguments: y, X, [weight,] use_bias[, arg_names].
    Columns make_columns(const std::vector<Row>& rows, bool use_weights, bool use_bias,
                         std::optional<std::string> arg_names = std::nullopt) {
        auto y = NullableColumn::create(DoubleColumn::create(), NullColumn::create());
        auto x = ColumnHelper::create_column(TypeDescriptor::create_array_type(TypeDescriptor(TYPE_DOUBLE)), false);
        auto weight = DoubleColumn::create();
        for (const auto& row : rows) {
            if (row.y.has_value()) {
                y->append_datum(Datum(*row.y));
            } else {
                y->append_nulls(1);
            }
            DatumArray elements;
            for (const auto& v : row.x) {
                elements.push_back(v.has_value() ? Datum(*v) : Datum());
            }
            x->append_datum(Datum(elements));
            weight->append(row.weight);
        }
        Columns columns{std::move(y), std::move(x)};
        if (use_weights) {
            columns.emplace_back(std::move(weight));
        }
        auto bias = BooleanColumn::create();
        bias->append(use_bias);
        columns.emplace_back(ConstColumn::create(std::move(bias), rows.size()));
        if (arg_names.has_value()) {
            auto names = BinaryColumn::create();
            names->append(*arg_names);
            columns.emplace_back(ConstColumn::create(std::move(names), rows.size()));
        }
        return columns;
    }

    static void update(const AggregateFunction* func, FunctionContext* ctx, const Columns& columns, AggDataPtr state) {
        std::vector<const Column*> raw;
        for (const auto& c : columns) {
            raw.push_back(c.get());
        }
        func->update_batch_single_state(ctx, columns[0]->size(), raw.data(), state);
    }

    std::string serialize(const AggregateFunction* func, AggDataPtr state) {
        auto column = BinaryColumn::create();
        func->serialize_to_column(_ctx, state, column.get());
        return column->get_slice(0).to_string();
    }

    void merge(const AggregateFunction* func, AggDataPtr state, const std::string& serialized) {
        auto column = BinaryColumn::create();
        column->append(serialized);
        func->merge(_ctx, column.get(), state, 0);
    }

    // Appends XTX_inv and XTX, given as JSON text, or NULL for nullopt, to the columns of a call with arg_names.
    static void add_matrices(Columns& columns, std::optional<std::string> XTX_inv, std::optional<std::string> XTX) {
        size_t num_rows = columns[0]->size();
        for (const auto& text : {XTX_inv, XTX}) {
            if (!text.has_value()) {
                columns.emplace_back(ColumnHelper::create_const_null_column(num_rows));
                continue;
            }
            auto json = JsonColumn::create();
            json->append(JsonValue::parse(*text).value());
            columns.emplace_back(ConstColumn::create(std::move(json), num_rows));
        }
    }

    // What ols_train/wls_train returns as JSON text.
    std::string finalize_json(const AggregateFunction* func, AggDataPtr state) {
        auto result = NullableColumn::create(JsonColumn::create(), NullColumn::create());
        func->finalize_to_column(_ctx, state, result.get());
        return down_cast<const JsonColumn*>(result->data_column().get())->get_object(0)->to_string().value();
    }

    // The Std. Error column of the report's coefficient table.
    static std::vector<std::string> std_errors(const std::string& report) {
        std::vector<std::string> errors;
        std::istringstream lines(report.substr(report.find("Std. Error")));
        std::string line;
        std::getline(lines, line);
        while (std::getline(lines, line) && !line.empty()) {
            std::istringstream fields(line);
            std::string name, estimate, error;
            fields >> name >> estimate >> error;
            errors.push_back(error);
        }
        return errors;
    }

    // The coefficients ols_train/wls_train returns, or nullopt for a NULL result.
    std::optional<std::vector<double>> finalize_model(const AggregateFunction* func, AggDataPtr state) {
        auto result = NullableColumn::create(JsonColumn::create(), NullColumn::create());
        func->finalize_to_column(_ctx, state, result.get());
        if (result->is_null(0)) {
            return std::nullopt;
        }
        const JsonValue* json = down_cast<const JsonColumn*>(result->data_column().get())->get_object(0);
        std::vector<double> coef;
        for (const auto& v : vpack::ArrayIterator(json->to_vslice().get("coef"))) {
            coef.push_back(v.getNumber<double>());
        }
        return coef;
    }

    // The report, or "" when finalize wrote no row because it failed.
    std::string finalize_report(const AggregateFunction* func, AggDataPtr state) {
        auto result = BinaryColumn::create();
        func->finalize_to_column(_ctx, state, result.get());
        return result->empty() ? "" : result->get_slice(0).to_string();
    }

    static void expect_coef(const std::vector<double>& actual, const std::vector<double>& expected) {
        ASSERT_EQ(expected.size(), actual.size());
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_NEAR(expected[i], actual[i], 1e-9 * std::max(1.0, std::fabs(expected[i]))) << "coef " << i;
        }
    }

    std::unique_ptr<FunctionUtils> _utils;
    FunctionContext* _ctx = nullptr;
};

const AggregateFunction* ols_train() {
    return get_aggregate_function("ols_train", TYPE_DOUBLE, TYPE_JSON, false);
}

} // namespace

TEST_F(OlsTest, fitsLinearModelWithAndWithoutIntercept) {
    make_context(false, 3);
    const auto* func = ols_train();
    ASSERT_NE(nullptr, func);
    auto rows = make_rows(1000);
    for (bool use_bias : {true, false}) {
        auto state = ManagedAggrState::create(_ctx, func);
        update(func, _ctx, make_columns(rows, false, use_bias), state->state());
        ASSERT_FALSE(_ctx->has_error());
        auto coef = finalize_model(func, state->state());
        ASSERT_TRUE(coef.has_value());
        expect_coef(*coef, reference_coef(rows, use_bias));
    }
}

TEST_F(OlsTest, mergedPartialStatesMatchOneState) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto rows = make_rows(900);
    std::vector<Row> first(rows.begin(), rows.begin() + 400);
    std::vector<Row> second(rows.begin() + 400, rows.end());

    auto part1 = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(first, false, true), part1->state());
    auto part2 = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(second, false, true), part2->state());
    // A partial state that saw no rows, such as one from an instance that read nothing.
    auto empty = ManagedAggrState::create(_ctx, func);

    auto merged = ManagedAggrState::create(_ctx, func);
    merge(func, merged->state(), serialize(func, part1->state()));
    merge(func, merged->state(), serialize(func, empty->state()));
    merge(func, merged->state(), serialize(func, part2->state()));
    ASSERT_FALSE(_ctx->has_error());

    auto coef = finalize_model(func, merged->state());
    ASSERT_TRUE(coef.has_value());
    expect_coef(*coef, reference_coef(rows, true));
}

TEST_F(OlsTest, streamingSerializeFormatMergesToSameModel) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto rows = make_rows(300);
    auto columns = make_columns(rows, false, true);
    auto serialized = BinaryColumn::create()->as_mutable_ptr();
    func->convert_to_serialize_format(_ctx, columns, rows.size(), serialized);
    ASSERT_EQ(rows.size(), serialized->size());

    auto merged = ManagedAggrState::create(_ctx, func);
    for (size_t i = 0; i < serialized->size(); ++i) {
        func->merge(_ctx, serialized.get(), merged->state(), i);
    }
    ASSERT_FALSE(_ctx->has_error());
    auto coef = finalize_model(func, merged->state());
    ASSERT_TRUE(coef.has_value());
    expect_coef(*coef, reference_coef(rows, true));
}

TEST_F(OlsTest, skipsRowsWithNulls) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto rows = make_rows(200);
    auto with_nulls = rows;
    with_nulls.push_back(Row{std::nullopt, {1.0, 2.0}, 1});
    with_nulls.push_back(Row{100.0, {std::nullopt, 2.0}, 1});
    with_nulls.insert(with_nulls.begin(), Row{-100.0, {3.0, std::nullopt}, 1});

    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(with_nulls, false, true), state->state());
    ASSERT_FALSE(_ctx->has_error());
    auto coef = finalize_model(func, state->state());
    ASSERT_TRUE(coef.has_value());
    expect_coef(*coef, reference_coef(rows, true));
}

TEST_F(OlsTest, emptyInputGivesNull) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto state = ManagedAggrState::create(_ctx, func);
    EXPECT_FALSE(finalize_model(func, state->state()).has_value());
    EXPECT_FALSE(_ctx->has_error());
}

TEST_F(OlsTest, rejectsXOfDifferentLengths) {
    make_context(false, 3);
    const auto* func = ols_train();
    std::vector<Row> rows{Row{1.0, {1.0, 2.0}, 1}, Row{2.0, {1.0}, 1}};
    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(rows, false, true), state->state());
    ASSERT_TRUE(_ctx->has_error());
    EXPECT_NE(std::string::npos, std::string(_ctx->error_msg()).find("same length"));
}

TEST_F(OlsTest, rejectsMergingModelsOfDifferentShape) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto two = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(make_rows(10), false, true), two->state());
    auto one = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns({Row{1.0, {1.0}, 1}, Row{2.0, {3.0}, 1}}, false, true), one->state());
    ASSERT_FALSE(_ctx->has_error());

    merge(func, two->state(), serialize(func, one->state()));
    ASSERT_TRUE(_ctx->has_error());
}

TEST_F(OlsTest, weightIsTheSameAsRepeatingTheRow) {
    make_context(true, 4);
    const auto* func = get_aggregate_function("wls_train", TYPE_DOUBLE, TYPE_JSON, false);
    ASSERT_NE(nullptr, func);
    auto rows = make_rows(120);
    std::vector<Row> repeated;
    for (size_t i = 0; i < rows.size(); ++i) {
        rows[i].weight = static_cast<double>(i % 3);
        for (size_t r = 0; r < i % 3; ++r) {
            repeated.push_back(Row{rows[i].y, rows[i].x, 1});
        }
    }
    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(rows, true, true), state->state());
    ASSERT_FALSE(_ctx->has_error());
    auto coef = finalize_model(func, state->state());
    ASSERT_TRUE(coef.has_value());
    expect_coef(*coef, reference_coef(repeated, true));

    std::vector<Row> negative{Row{1.0, {1.0, 2.0}, -1}};
    auto bad = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(negative, true, true), bad->state());
    EXPECT_TRUE(_ctx->has_error());
}

TEST_F(OlsTest, reportNamesTheVariables) {
    make_context(false, 4);
    const auto* func = get_aggregate_function("ols", TYPE_DOUBLE, TYPE_VARCHAR, false);
    ASSERT_NE(nullptr, func);
    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(make_rows(100), false, true, "score, hours, cost"), state->state());
    ASSERT_FALSE(_ctx->has_error());
    std::string report = finalize_report(func, state->state());
    EXPECT_NE(std::string::npos, report.find("lm( formula = score ~ hours + cost )")) << report;
    EXPECT_NE(std::string::npos, report.find("(Intercept)")) << report;
    EXPECT_NE(std::string::npos, report.find("\nhours ")) << report;
    EXPECT_NE(std::string::npos, report.find("degrees of freedom")) << report;

    // The names and the intercept survive serialization.
    auto merged = ManagedAggrState::create(_ctx, func);
    merge(func, merged->state(), serialize(func, state->state()));
    EXPECT_EQ(report, finalize_report(func, merged->state()));

    // Fewer rows than the model has parameters cannot be fitted.
    auto small = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(make_rows(3), false, true, "score, hours, cost"), small->state());
    EXPECT_NE(std::string::npos, finalize_report(func, small->state()).find("too less data"));
}

// x2 is exactly twice x1, so XTX is singular: x2 is dropped with a zero coefficient and the rest is the model of
// y on x1 alone.
TEST_F(OlsTest, collinearVariableGetsZeroCoefficient) {
    make_context(false, 3);
    const auto* func = ols_train();
    std::vector<Row> rows;
    std::vector<Row> without_x2;
    for (size_t i = 0; i < 20; ++i) {
        double x1 = (i % 2) * 2.0;
        double y = 3 + 2 * x1 + static_cast<double>(i % 3) * 0.5;
        rows.push_back(Row{y, {x1, 2 * x1}, 1});
        without_x2.push_back(Row{y, {x1}, 1});
    }
    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(rows, false, true), state->state());
    ASSERT_FALSE(_ctx->has_error());
    auto coef = finalize_model(func, state->state());
    ASSERT_TRUE(coef.has_value());
    auto expected = reference_coef(without_x2, true);
    expect_coef(*coef, {expected[0], 0, expected[1]});
}

TEST_F(OlsTest, tooFewRowsGiveAnErrorInTheModel) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(make_rows(1), false, true), state->state());
    ASSERT_FALSE(_ctx->has_error());
    std::string json = finalize_json(func, state->state());
    EXPECT_NE(std::string::npos, json.find("\"Error\"")) << json;
    EXPECT_NE(std::string::npos, json.find("num_rows(1) is less than 2")) << json;
    EXPECT_EQ(std::string::npos, json.find("coef")) << json;
}

TEST_F(OlsTest, reportRejectsAWrongNumberOfNames) {
    make_context(false, 4);
    const auto* func = get_aggregate_function("ols", TYPE_DOUBLE, TYPE_VARCHAR, false);
    auto state = ManagedAggrState::create(_ctx, func);
    update(func, _ctx, make_columns(make_rows(50), false, true, "score, hours"), state->state());
    ASSERT_FALSE(_ctx->has_error());
    EXPECT_EQ("Size of argument_names should be 3, but get 2", finalize_report(func, state->state()));
}

// With XTX_inv and XTX, the squared standard errors are the diagonal of XTX_inv * XTX * XTX_inv.
TEST_F(OlsTest, givenMatricesSetTheStandardErrors) {
    make_context(false, 6);
    const auto* func = get_aggregate_function("ols", TYPE_DOUBLE, TYPE_VARCHAR, false);
    auto rows = make_rows(50);
    auto fit = [&](std::optional<std::string> XTX_inv, std::optional<std::string> XTX) {
        auto columns = make_columns(rows, false, true, "");
        add_matrices(columns, std::move(XTX_inv), std::move(XTX));
        auto state = ManagedAggrState::create(_ctx, func);
        update(func, _ctx, columns, state->state());
        return finalize_report(func, state->state());
    };

    std::string report = fit("[[2,0,0],[0,2,0],[0,0,2]]", "[[1,0,0],[0,1,0],[0,0,1]]");
    ASSERT_FALSE(_ctx->has_error());
    EXPECT_EQ((std::vector<std::string>{"2.000000", "2.000000", "2.000000"}), std_errors(report)) << report;

    // The matrices must be square and match the model, and hold only numbers.
    EXPECT_NE(std::string::npos, fit("[[1,0],[0,1]]", "[[1,0],[0,1]]").find("check failed"));
    EXPECT_NE(std::string::npos, fit("[[1,0,0],[0,1],[0,0,1]]", "[[1,0,0],[0,1,0],[0,0,1]]").find("invalid matrix"));
    std::string not_a_number = fit("[[1,0,0],[0,1,0],[0,0,1]]", R"([["a",0,0],[0,1,0],[0,0,1]])");
    EXPECT_EQ(std::string::npos, not_a_number.find("Coefficients")) << not_a_number;
    ASSERT_FALSE(_ctx->has_error());

    EXPECT_EQ("", fit(std::nullopt, "[[1,0,0],[0,1,0],[0,0,1]]"));
    ASSERT_TRUE(_ctx->has_error());
    EXPECT_NE(std::string::npos, std::string(_ctx->error_msg()).find("must not be NULL"));
}

TEST_F(OlsTest, resetForgetsTheRowsSeen) {
    make_context(false, 3);
    const auto* func = ols_train();
    auto rows = make_rows(200);
    std::vector<Row> first(rows.begin(), rows.begin() + 100);
    std::vector<Row> second(rows.begin() + 100, rows.end());
    for (auto& row : second) {
        row.x.pop_back();
    }

    auto state = ManagedAggrState::create(_ctx, func);
    auto first_columns = make_columns(first, false, true);
    update(func, _ctx, first_columns, state->state());
    func->reset(_ctx, first_columns, state->state());
    // After the reset the state takes X of another length.
    update(func, _ctx, make_columns(second, false, false), state->state());
    ASSERT_FALSE(_ctx->has_error());
    auto coef = finalize_model(func, state->state());
    ASSERT_TRUE(coef.has_value());
    expect_coef(*coef, reference_coef(second, false));

    func->reset(_ctx, first_columns, state->state());
    EXPECT_FALSE(finalize_model(func, state->state()).has_value());
}

TEST_F(OlsTest, noRowsIntoANotNullResultIsAnError) {
    make_context(false, 3);
    const auto* func = get_aggregate_function("ols", TYPE_DOUBLE, TYPE_VARCHAR, false);
    auto state = ManagedAggrState::create(_ctx, func);
    EXPECT_EQ("", finalize_report(func, state->state()));
    ASSERT_TRUE(_ctx->has_error());
    EXPECT_NE(std::string::npos, std::string(_ctx->error_msg()).find("no input rows"));
}

} // namespace starrocks
