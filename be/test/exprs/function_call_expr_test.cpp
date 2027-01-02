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

#include "exprs/function_call_expr.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cmath>

#include "base/testutil/assert.h"
#include "butil/time.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "common/bloom_filter.h"
#include "exprs/binary_predicate.h"
#include "exprs/cast_expr.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/mock_vectorized_expr.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"

namespace starrocks {

class VectorizedFunctionCallExprTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::INT;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    }

public:
    RuntimeState _runtime_state;
    TExprNode expr_node;
};

TEST_F(VectorizedFunctionCallExprTest, mathPiExprTest) {
    TFunction function;
    TFunctionName functionName;
    functionName.__set_db_name("db");
    functionName.__set_function_name("pi");

    function.__set_name(functionName);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);

    std::vector<TTypeDesc> vec;
    function.__set_arg_types(vec);
    function.__set_has_var_args(false);
    function.__set_fid(10010);

    expr_node.__set_fn(function);

    VectorizedFunctionCallExpr expr(expr_node);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};

    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    ColumnPtr result = expr.evaluate(&exprContext, nullptr);

    ASSERT_TRUE(result->is_constant());
    ASSERT_FALSE(result->is_numeric());

    {
        double value = ColumnHelper::get_const_value<TYPE_DOUBLE>(result);
        ASSERT_EQ(M_PI, value);
    }

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

// rand() returns a new value per call: a conjunct holding it anywhere must be evaluated per row (see
// HiveDataSource::_decompose_conjunct_ctxs), while a deterministic call over the same children must not be flagged.
TEST_F(VectorizedFunctionCallExprTest, containsRandomValue) {
    auto make_fn = [](const std::string& name, int64_t fid) {
        TFunction function;
        TFunctionName functionName;
        functionName.__set_db_name("db");
        functionName.__set_function_name(name);
        function.__set_name(functionName);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_arg_types(std::vector<TTypeDesc>{});
        function.__set_has_var_args(false);
        function.__set_fid(fid);
        return function;
    };

    TExprNode rand_node = expr_node;
    rand_node.__set_fn(make_fn("rand", 10300));
    VectorizedFunctionCallExpr rand_expr(rand_node);

    TExprNode mod_node = expr_node;
    mod_node.__set_fn(make_fn("mod", 10252));
    VectorizedFunctionCallExpr with_rand(mod_node);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 5, 10);
    with_rand.add_child(&col1);
    with_rand.add_child(&rand_expr);

    VectorizedFunctionCallExpr without_rand(mod_node);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 5, 10);
    MockVectorizedExpr<TYPE_INT> col3(expr_node, 5, 3);
    without_rand.add_child(&col2);
    without_rand.add_child(&col3);

    ExprContext with_rand_ctx(&with_rand);
    ExprContext without_rand_ctx(&without_rand);
    std::vector<ExprContext*> expr_ctxs = {&with_rand_ctx, &without_rand_ctx};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));

    ASSERT_TRUE(rand_expr.returns_random_value());
    ASSERT_TRUE(rand_expr.contains_random_value());
    ASSERT_FALSE(with_rand.returns_random_value());
    ASSERT_TRUE(with_rand.contains_random_value());
    ASSERT_FALSE(without_rand.contains_random_value());
    ASSERT_FALSE(col1.contains_random_value());

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(VectorizedFunctionCallExprTest, mathModExprTest) {
    TFunction function;
    TFunctionName functionName;
    functionName.__set_db_name("db");
    functionName.__set_function_name("mode");

    function.__set_name(functionName);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);

    std::vector<TTypeDesc> vec;
    function.__set_arg_types(vec);
    function.__set_has_var_args(false);
    function.__set_fid(10252);

    expr_node.__set_fn(function);

    VectorizedFunctionCallExpr expr(expr_node);

    MockVectorizedExpr<TYPE_INT> col1(expr_node, 5, 10);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 5, 3);

    expr.add_child(&col1);
    expr.add_child(&col2);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};

    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    ColumnPtr result = expr.evaluate(&exprContext, nullptr);

    ASSERT_FALSE(result->is_constant());
    ASSERT_FALSE(result->is_numeric());
    ASSERT_TRUE(result->is_nullable());

    {
        auto value = ColumnHelper::cast_to<TYPE_INT>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        for (const int& j : value->get_data()) {
            ASSERT_EQ(1, j);
        }
    }

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(VectorizedFunctionCallExprTest, mathLeastExprTest) {
    TFunction function;
    TFunctionName functionName;
    functionName.__set_db_name("db");
    functionName.__set_function_name("mode");

    function.__set_name(functionName);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);

    std::vector<TTypeDesc> vec;
    function.__set_arg_types(vec);
    function.__set_has_var_args(false);
    function.__set_fid(10282);

    expr_node.__set_fn(function);

    VectorizedFunctionCallExpr expr(expr_node);

    MockVectorizedExpr<TYPE_INT> col1(expr_node, 5, 10);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 5, 3);
    MockVectorizedExpr<TYPE_INT> col3(expr_node, 5, 20);
    MockVectorizedExpr<TYPE_INT> col4(expr_node, 5, 1);
    MockVectorizedExpr<TYPE_INT> col5(expr_node, 5, 15);
    MockVectorizedExpr<TYPE_INT> col6(expr_node, 5, 2);
    MockVectorizedExpr<TYPE_INT> col7(expr_node, 5, 5);

    expr.add_child(&col1);
    expr.add_child(&col2);
    expr.add_child(&col3);
    expr.add_child(&col4);
    expr.add_child(&col5);
    expr.add_child(&col6);
    expr.add_child(&col7);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};

    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    ColumnPtr result = expr.evaluate(&exprContext, nullptr);

    ASSERT_FALSE(result->is_constant());
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    {
        auto value = ColumnHelper::cast_to<TYPE_INT>(result);

        for (const int& j : value->get_data()) {
            ASSERT_EQ(1, j);
        }
    }

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(VectorizedFunctionCallExprTest, mathNullGreatestExprTest) {
    TFunction function;
    TFunctionName functionName;
    functionName.__set_db_name("db");
    functionName.__set_function_name("mode");

    function.__set_name(functionName);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);

    std::vector<TTypeDesc> vec;
    function.__set_arg_types(vec);
    function.__set_has_var_args(false);
    function.__set_fid(10292);

    expr_node.__set_fn(function);

    VectorizedFunctionCallExpr expr(expr_node);

    MockVectorizedExpr<TYPE_INT> col1(expr_node, 5, 10);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 5, 3);
    MockNullVectorizedExpr<TYPE_INT> col3(expr_node, 5, 20);
    MockVectorizedExpr<TYPE_INT> col4(expr_node, 5, 1);
    MockVectorizedExpr<TYPE_INT> col5(expr_node, 5, 15);
    MockVectorizedExpr<TYPE_INT> col6(expr_node, 5, 2);
    MockVectorizedExpr<TYPE_INT> col7(expr_node, 5, 5);

    expr.add_child(&col1);
    expr.add_child(&col2);
    expr.add_child(&col3);
    expr.add_child(&col4);
    expr.add_child(&col5);
    expr.add_child(&col6);
    expr.add_child(&col7);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};

    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));
    ColumnPtr result = expr.evaluate(&exprContext, nullptr);

    ASSERT_FALSE(result->is_constant());
    ASSERT_FALSE(result->is_numeric());
    ASSERT_TRUE(result->is_nullable());

    {
        auto value = ColumnHelper::cast_to<TYPE_INT>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        for (int k = 0; k < result->size(); ++k) {
            if (k % 2) {
                ASSERT_TRUE(result->is_null(k));
            } else {
                ASSERT_FALSE(result->is_null(k));
            }
        }

        for (const int& j : value->get_data()) {
            ASSERT_EQ(20, j);
        }
    }

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(VectorizedFunctionCallExprTest, prepareFaileCase) {
    TFunction function;
    TFunctionName functionName;
    functionName.__set_db_name("db");
    functionName.__set_function_name("mode");

    function.__set_name(functionName);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);

    std::vector<TTypeDesc> vec;
    function.__set_arg_types(vec);
    function.__set_has_var_args(false);

    expr_node.__set_fn(function);

    VectorizedFunctionCallExpr expr(expr_node);

    MockVectorizedExpr<TYPE_INT> col1(expr_node, 5, 10);

    expr.add_child(&col1);

    ExprContext exprContext(&expr);
    exprContext._is_clone = true;

    ASSERT_FALSE(expr.prepare(nullptr, &exprContext).ok());
    exprContext.close(nullptr);
}

TEST_F(VectorizedFunctionCallExprTest, prepare_close) {
    TFunction func;
    func.__set_fid(60010); // like
    func.__set_binary_type(TFunctionBinaryType::BUILTIN);

    TExprNode expr_node;
    expr_node.__set_fn(func);
    expr_node.__set_opcode(TExprOpcode::ADD);
    expr_node.__set_child_type(TPrimitiveType::INT);
    expr_node.__set_node_type(TExprNodeType::BINARY_PRED);
    expr_node.__set_num_children(2);
    expr_node.__set_type(gen_type_desc(TPrimitiveType::BOOLEAN));

    VectorizedFunctionCallExpr expr(expr_node);
    ColumnRef col1(TypeDescriptor::create_varbinary_type(10), 1);
    ColumnRef col2(TypeDescriptor::create_varbinary_type(10), 2);
    expr.add_child(&col1);
    expr.add_child(&col2);

    ExprContext expr_context(&expr);
    Status st = expr_context.prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());
    st = expr_context.open(&_runtime_state);
    ASSERT_TRUE(st.ok());
    expr_context.close(&_runtime_state);
}

// A copy is prepared with its own ExprContext. When that prepare fails before the copy registers its function, closing
// it must not look up the index the source got from the source's ExprContext.
TEST_F(VectorizedFunctionCallExprTest, closeCopyAfterFailedPrepare) {
    TFunction func;
    func.__set_fid(60010); // like, which has a close function
    func.__set_binary_type(TFunctionBinaryType::BUILTIN);
    expr_node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    expr_node.__set_fn(func);

    VectorizedFunctionCallExpr expr(expr_node);
    ColumnRef col1(TYPE_VARCHAR_DESC, 1);
    ColumnRef col2(TYPE_VARCHAR_DESC, 2);
    expr.add_child(&col1);
    expr.add_child(&col2);

    ExprContext expr_context(&expr);
    ASSERT_OK(expr_context.prepare(&_runtime_state));
    ASSERT_OK(expr_context.open(&_runtime_state));
    ASSERT_EQ(0, expr._fn_context_index);

    ObjectPool pool;
    auto* copy = down_cast<VectorizedFunctionCallExpr*>(Expr::copy(&pool, &expr));
    ASSERT_NE(nullptr, copy->get_function_desc());
    ASSERT_NE(nullptr, copy->get_function_desc()->close_function);
    copy->_fn.__isset.fid = false;
    {
        ExprContext copy_context(copy);
        ASSERT_FALSE(copy_context.prepare(&_runtime_state).ok());
        ASSERT_TRUE(copy_context._fn_contexts.empty());
    }

    expr_context.close(&_runtime_state);
}

// BE has no min that takes CHAR and returns VARCHAR, so open() must fail before any row reaches the missing function.
TEST_F(VectorizedFunctionCallExprTest, openRejectsAggStateFunctionWithoutNestedFunction) {
    auto open_min_state_function = [&](const std::string& func_name, int num_args,
                                       const TypeDescriptor& min_arg_type) -> Status {
        TAggStateDesc agg_state_desc;
        agg_state_desc.__set_agg_func_name("min");
        agg_state_desc.__set_arg_types({min_arg_type.to_thrift()});
        agg_state_desc.__set_ret_type(TYPE_VARCHAR_DESC.to_thrift());
        agg_state_desc.__set_result_nullable(true);
        agg_state_desc.__set_func_version(1);

        TFunctionName function_name;
        function_name.__set_function_name(func_name);
        TFunction function;
        function.__set_name(function_name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_agg_state_desc(agg_state_desc);

        TExprNode call_node;
        call_node.__set_node_type(TExprNodeType::FUNCTION_CALL);
        call_node.__set_num_children(num_args);
        call_node.__set_type(TYPE_VARCHAR_DESC.to_thrift());
        call_node.__set_fn(function);

        VectorizedFunctionCallExpr call(call_node);
        ColumnRef arg(min_arg_type, 1);
        for (int i = 0; i < num_args; ++i) {
            call.add_child(&arg);
        }

        ExprContext context(&call);
        RETURN_IF_ERROR(context.prepare(&_runtime_state));
        Status status = context.open(&_runtime_state);
        context.close(&_runtime_state);
        return status;
    };

    const std::vector<std::pair<std::string, int>> state_functions = {
            {"min_state", 1}, {"min_state_union", 2}, {"min_state_merge", 1}};
    for (const auto& [func_name, num_args] : state_functions) {
        SCOPED_TRACE(func_name);
        ASSERT_OK(open_min_state_function(func_name, num_args, TYPE_VARCHAR_DESC));

        Status status = open_min_state_function(func_name, num_args, TypeDescriptor::create_char_type(8));
        ASSERT_TRUE(status.is_internal_error()) << status;
        ASSERT_NE(std::string::npos, status.to_string().find("fails to get the nested agg func")) << status;
    }
}

// ---------------------------------------------------------------------------
// ngram_bloom_filter pushdown helper: validates needle, lowers it via the
// ICU/ASCII path matching the writer, and probes the bloom filter. These
// tests cover the index-side reader path for ngram_bf with UTF-8 needles.
// ---------------------------------------------------------------------------

class NgramBloomFilterPushdownTest : public ::testing::Test {
protected:
    static TExprNode make_typed_node(TPrimitiveType::type t) {
        TExprNode n;
        n.node_type = TExprNodeType::SLOT_REF;
        n.num_children = 0;
        n.type = gen_type_desc(t);
        return n;
    }

    TExprNode build_ngram_call_node() {
        TFunction function;
        TFunctionName functionName;
        functionName.__set_function_name("ngram_search_case_insensitive");
        function.__set_name(functionName);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_fid(30441);
        function.__set_has_var_args(false);
        std::vector<TTypeDesc> arg_types = {
                gen_type_desc(TPrimitiveType::VARCHAR),
                gen_type_desc(TPrimitiveType::VARCHAR),
                gen_type_desc(TPrimitiveType::INT),
        };
        function.__set_arg_types(arg_types);
        function.__set_ret_type(gen_type_desc(TPrimitiveType::DOUBLE));

        TExprNode parent;
        parent.node_type = TExprNodeType::FUNCTION_CALL;
        parent.num_children = 3;
        parent.type = gen_type_desc(TPrimitiveType::DOUBLE);
        parent.__set_fn(function);
        return parent;
    }

    std::unique_ptr<BloomFilter> make_bf_with_cyrillic_lowered_trigrams() {
        std::unique_ptr<BloomFilter> bf;
        EXPECT_OK(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf));
        EXPECT_OK(bf->init(16, 0.05, HashStrategyPB::HASH_MURMUR3_X64_64));
        // Lowercase Cyrillic character trigrams of "привет" (each char is 2 bytes).
        bf->add_bytes("при", 6);
        bf->add_bytes("рив", 6);
        bf->add_bytes("иве", 6);
        bf->add_bytes("вет", 6);
        return bf;
    }

    RuntimeState _runtime_state;
};

TEST_F(NgramBloomFilterPushdownTest, MatchUtf8CaseInsensitiveLowersNeedle) {
    TExprNode varchar_node = make_typed_node(TPrimitiveType::VARCHAR);
    TExprNode int_node = make_typed_node(TPrimitiveType::INT);
    TExprNode parent_node = build_ngram_call_node();

    VectorizedFunctionCallExpr expr(parent_node);
    MockColumnExpr haystack(varchar_node, BinaryColumn::create());
    MockConstVectorizedExpr<TYPE_VARCHAR> needle(varchar_node, "ПРИВЕТ");
    MockConstVectorizedExpr<TYPE_INT> gram_num(int_node, 3);
    expr.add_child(&haystack);
    expr.add_child(&needle);
    expr.add_child(&gram_num);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    auto bf = make_bf_with_cyrillic_lowered_trigrams();
    NgramBloomFilterReaderOptions opts;
    opts.index_gram_num = 3;
    opts.index_case_sensitive = false;

    // Needle "ПРИВЕТ" lowered via utf8_tolower to "привет"; all 4 trigrams hit
    // the bloom filter, so the helper must report the page as a candidate.
    EXPECT_TRUE(expr.ngram_bloom_filter(&exprContext, bf.get(), opts));

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(NgramBloomFilterPushdownTest, MissUtf8CaseInsensitiveFiltersPage) {
    _runtime_state._query_options.__set_ngram_search_support_utf8(true);
    TExprNode varchar_node = make_typed_node(TPrimitiveType::VARCHAR);
    TExprNode int_node = make_typed_node(TPrimitiveType::INT);
    TExprNode parent_node = build_ngram_call_node();

    VectorizedFunctionCallExpr expr(parent_node);
    MockColumnExpr haystack(varchar_node, BinaryColumn::create());
    MockConstVectorizedExpr<TYPE_VARCHAR> needle(varchar_node, "ПОКА");
    MockConstVectorizedExpr<TYPE_INT> gram_num(int_node, 3);
    expr.add_child(&haystack);
    expr.add_child(&needle);
    expr.add_child(&gram_num);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    auto bf = make_bf_with_cyrillic_lowered_trigrams();
    NgramBloomFilterReaderOptions opts;
    opts.index_gram_num = 3;
    opts.index_case_sensitive = false;

    // Needle "ПОКА" lowered to "пока" produces trigrams "пок", "ока" — neither
    // present in the bloom filter that was populated for "привет".
    EXPECT_FALSE(expr.ngram_bloom_filter(&exprContext, bf.get(), opts));

    // Without UTF-8 support ngram_search compares ngrams of bytes, which the index does not have.
    _runtime_state._query_options.__set_ngram_search_support_utf8(false);
    exprContext.fn_context(expr._fn_context_index)->get_ngram_state().reset();
    EXPECT_TRUE(expr.ngram_bloom_filter(&exprContext, bf.get(), opts));

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(NgramBloomFilterPushdownTest, InvalidUtf8NeedleDisablesIndex) {
    TExprNode varchar_node = make_typed_node(TPrimitiveType::VARCHAR);
    TExprNode int_node = make_typed_node(TPrimitiveType::INT);
    TExprNode parent_node = build_ngram_call_node();

    VectorizedFunctionCallExpr expr(parent_node);
    MockColumnExpr haystack(varchar_node, BinaryColumn::create());
    // 0xC0 0xC1 are illegal lead bytes in UTF-8.
    MockConstVectorizedExpr<TYPE_VARCHAR> needle(varchar_node, std::string("\xC0\xC1\xFE", 3));
    MockConstVectorizedExpr<TYPE_INT> gram_num(int_node, 3);
    expr.add_child(&haystack);
    expr.add_child(&needle);
    expr.add_child(&gram_num);

    ExprContext exprContext(&expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    auto bf = make_bf_with_cyrillic_lowered_trigrams();
    NgramBloomFilterReaderOptions opts;
    opts.index_gram_num = 3;
    opts.index_case_sensitive = false;

    // Invalid UTF-8 needle: helper short-circuits with index_useful=false and
    // returns true so the page is not filtered out by the bloom filter.
    EXPECT_TRUE(expr.ngram_bloom_filter(&exprContext, bf.get(), opts));

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

TEST_F(NgramBloomFilterPushdownTest, ZeroGramNumDisablesIndex) {
    TExprNode varchar_node = make_typed_node(TPrimitiveType::VARCHAR);
    TExprNode int_node = make_typed_node(TPrimitiveType::INT);
    TExprNode parent_node = build_ngram_call_node();

    VectorizedFunctionCallExpr expr(parent_node);
    MockColumnExpr haystack(varchar_node, BinaryColumn::create());
    MockConstVectorizedExpr<TYPE_VARCHAR> needle(varchar_node, "legacy-ngram-index");
    MockConstVectorizedExpr<TYPE_INT> gram_num(int_node, 3);
    expr.add_child(&haystack);
    expr.add_child(&needle);
    expr.add_child(&gram_num);

    ExprContext expr_context(&expr);
    std::vector<ExprContext*> expr_ctxs = {&expr_context};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    NgramBloomFilterReaderOptions opts;
    opts.index_gram_num = 3;
    opts.index_case_sensitive = false;
    std::unique_ptr<BloomFilter> bf;
    ASSERT_OK(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf));
    ASSERT_OK(bf->init(16, 0.05, HashStrategyPB::HASH_MURMUR3_X64_64));

    // Populate the expression-local cache from a valid rowset first. The
    // empty bloom filter makes the valid 3-gram probe reject the page.
    EXPECT_FALSE(expr.ngram_bloom_filter(&expr_context, bf.get(), opts));

    // A later legacy rowset must still leave the page unpruned, rather than
    // using the ngrams cached for the earlier valid rowset.
    opts.index_gram_num = 0;
    EXPECT_TRUE(expr.ngram_bloom_filter(&expr_context, bf.get(), opts));

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

// Every row of a page without the needle's ngrams has a similarity of 0: only a comparison that rejects 0 may skip it.
TEST_F(NgramBloomFilterPushdownTest, OnlyComparisonsRejectingZeroPrune) {
    TExprNode varchar_node = make_typed_node(TPrimitiveType::VARCHAR);
    TExprNode int_node = make_typed_node(TPrimitiveType::INT);
    TExprNode double_node = make_typed_node(TPrimitiveType::DOUBLE);
    double_node.node_type = TExprNodeType::FLOAT_LITERAL;
    auto bf = make_bf_with_cyrillic_lowered_trigrams();
    NgramBloomFilterReaderOptions opts;
    opts.index_gram_num = 3;
    opts.index_case_sensitive = false;

    struct Case {
        TExprOpcode::type op;
        double bound;
        bool prune;
    };
    for (const auto& c : std::vector<Case>{{TExprOpcode::GT, 0.5, true},
                                           {TExprOpcode::GT, 0, true},
                                           {TExprOpcode::GT, -1, false},
                                           {TExprOpcode::GE, 0.5, true},
                                           {TExprOpcode::GE, 0, false},
                                           {TExprOpcode::EQ, 1, true},
                                           {TExprOpcode::EQ, 0, false},
                                           {TExprOpcode::NE, 1, false},
                                           {TExprOpcode::LT, 0.5, false},
                                           {TExprOpcode::LE, 0, false}}) {
        VectorizedFunctionCallExpr ngram(build_ngram_call_node());
        MockColumnExpr haystack(varchar_node, BinaryColumn::create());
        MockConstVectorizedExpr<TYPE_VARCHAR> needle(varchar_node, "absent");
        MockConstVectorizedExpr<TYPE_INT> gram_num(int_node, 3);
        ngram.add_child(&haystack);
        ngram.add_child(&needle);
        ngram.add_child(&gram_num);

        TExprNode node;
        node.node_type = TExprNodeType::BINARY_PRED;
        node.__set_opcode(c.op);
        node.num_children = 2;
        node.__set_child_type(TPrimitiveType::DOUBLE);
        node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        std::unique_ptr<Expr> root(VectorizedBinaryPredicateFactory::from_thrift(node));
        MockConstVectorizedExpr<TYPE_DOUBLE> bound(double_node, c.bound);
        root->add_child(&ngram);
        root->add_child(&bound);

        ExprContext context(root.get());
        std::vector<ExprContext*> contexts = {&context};
        ASSERT_OK(ExprExecutor::prepare(contexts, &_runtime_state));
        ASSERT_OK(ExprExecutor::open(contexts, &_runtime_state));
        EXPECT_EQ(c.prune, context.support_ngram_bloom_filter()) << c.op << " " << c.bound;
        EXPECT_EQ(!c.prune, context.ngram_bloom_filter(bf.get(), opts)) << c.op << " " << c.bound;
        ExprExecutor::close(contexts, &_runtime_state);
    }
}

// The index has the ngrams of the column, not those of an expression over it.
TEST_F(NgramBloomFilterPushdownTest, ExpressionHaystackDoesNotPrune) {
    TExprNode varchar_node = make_typed_node(TPrimitiveType::VARCHAR);
    TExprNode int_node = make_typed_node(TPrimitiveType::INT);
    TExprNode call_node = make_typed_node(TPrimitiveType::VARCHAR);
    call_node.node_type = TExprNodeType::FUNCTION_CALL;

    VectorizedFunctionCallExpr expr(build_ngram_call_node());
    MockColumnExpr haystack(call_node, BinaryColumn::create());
    MockConstVectorizedExpr<TYPE_VARCHAR> needle(varchar_node, "absent");
    MockConstVectorizedExpr<TYPE_INT> gram_num(int_node, 3);
    expr.add_child(&haystack);
    expr.add_child(&needle);
    expr.add_child(&gram_num);

    ExprContext context(&expr);
    std::vector<ExprContext*> contexts = {&context};
    ASSERT_OK(ExprExecutor::prepare(contexts, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(contexts, &_runtime_state));
    EXPECT_FALSE(context.support_ngram_bloom_filter());
    ExprExecutor::close(contexts, &_runtime_state);
}

} // namespace starrocks
