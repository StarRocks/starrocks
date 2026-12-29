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

#include "exec/short_circuit.h"

#include <gtest/gtest.h>

#include "base/brpc/brpc.h"
#include "base/testutil/assert.h"
#include "common/util/thrift_util.h"
#include "exec/exec_env.h"
#include "gen_cpp/Data_types.h"
#include "gen_cpp/InternalService_types.h"
#include "runtime/descriptor_helper.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

// Runs `SELECT 7, 'abc'` as a constant plan, so that only the result sink differs between the cases.
class ShortCircuitExecutorTest : public ::testing::Test {
protected:
    static TExpr string_literal(const std::string& value) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::STRING_LITERAL);
        node.__set_type(TypeDescriptor::create_varchar_type(10).to_thrift());
        node.__set_num_children(0);
        node.__set_is_nullable(false);
        TStringLiteral literal;
        literal.__set_value(value);
        node.__set_string_literal(literal);
        TExpr expr;
        expr.nodes.emplace_back(node);
        return expr;
    }

    static TExpr int_literal(int64_t value) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_type(TypeDescriptor(TYPE_INT).to_thrift());
        node.__set_num_children(0);
        node.__set_is_nullable(false);
        TIntLiteral literal;
        literal.__set_value(value);
        node.__set_int_literal(literal);
        TExpr expr;
        expr.nodes.emplace_back(node);
        return expr;
    }

    static TExecShortCircuitParams make_params(TResultSinkType::type sink_type) {
        TDescriptorTableBuilder desc_tbl_builder;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).nullable(false).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder().string_type(10).nullable(false).build());
        tuple_builder.build(&desc_tbl_builder);

        TExecShortCircuitParams params;
        params.__set_desc_tbl(desc_tbl_builder.desc_tbl());
        const auto& slots = params.desc_tbl.slotDescriptors;
        const TupleId tuple_id = params.desc_tbl.tupleDescriptors[0].id;

        TUnionNode union_node;
        union_node.__set_tuple_id(tuple_id);
        union_node.__set_const_expr_lists({{int_literal(7), string_literal("abc")}});
        TPlanNode node;
        node.__set_node_id(1);
        node.__set_node_type(TPlanNodeType::UNION_NODE);
        node.__set_num_children(0);
        node.__set_limit(-1);
        node.row_tuples.push_back(tuple_id);
        node.__set_union_node(union_node);
        TPlan plan;
        plan.nodes.push_back(node);
        params.__set_plan(plan);

        std::vector<TExpr> output_exprs;
        for (const auto& slot : slots) {
            output_exprs.push_back(ExprsTestHelper::create_slot_expr(
                    ExprsTestHelper::create_slot_expr_node(tuple_id, slot.id, slot.slotType, false)));
        }
        params.__set_output_exprs(output_exprs);

        TResultSink result_sink;
        result_sink.__set_type(sink_type);
        TDataSink data_sink;
        data_sink.__set_type(TDataSinkType::RESULT_SINK);
        data_sink.__set_result_sink(result_sink);
        params.__set_data_sink(data_sink);
        params.__set_enable_profile(true);
        return params;
    }

    static Status run(TResultSinkType::type sink_type, TResultBatch* batch) {
        auto params = make_params(sink_type);
        ShortCircuitExecutor executor(ExecEnv::GetInstance());
        RETURN_IF_ERROR(executor.prepare(params));
        RETURN_IF_ERROR(executor.execute());
        brpc::Controller cntl;
        PExecShortCircuitResult response;
        RETURN_IF_ERROR(executor.fetch_data(&cntl, response));
        const std::string attachment = cntl.response_attachment().to_string();
        uint32_t len = attachment.size();
        return deserialize_thrift_msg(reinterpret_cast<const uint8_t*>(attachment.data()), &len, TProtocolType::BINARY,
                                      batch);
    }
};

TEST_F(ShortCircuitExecutorTest, mysql_sink) {
    TResultBatch batch;
    ASSERT_OK(run(TResultSinkType::MYSQL_PROTOCAL, &batch));
    ASSERT_EQ(1, batch.rows.size());
    // length-prefixed text fields
    ASSERT_EQ(std::string("\x01"
                          "7"
                          "\x03"
                          "abc"),
              batch.rows[0]);
}

TEST_F(ShortCircuitExecutorTest, http_sink) {
    TResultBatch batch;
    ASSERT_OK(run(TResultSinkType::HTTP_PROTOCAL, &batch));
    ASSERT_EQ(1, batch.rows.size());
    ASSERT_EQ("{\"data\":[7,\"abc\"]}\n", batch.rows[0]);
}

TEST_F(ShortCircuitExecutorTest, customized_sink) {
    TResultBatch batch;
    ASSERT_OK(run(TResultSinkType::CUSTOMIZED, &batch));
    ASSERT_EQ(1, batch.rows.size());
    ASSERT_FALSE(batch.rows[0].empty());
}

TEST_F(ShortCircuitExecutorTest, unsupported_sink) {
    TResultBatch batch;
    ASSERT_FALSE(run(TResultSinkType::ARROW_FLIGHT_PROTOCAL, &batch).ok());
}

} // namespace starrocks
