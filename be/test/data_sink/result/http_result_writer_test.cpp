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

#include "data_sink/result/http_result_writer.h"

#include <gtest/gtest.h>

#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/uid_util.h"
#include "column/vectorized_fwd.h"
#include "compute_env/result/buffer_control_block.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"

namespace starrocks {

static ChunkPtr create_chunk(SchemaPtr schema, int col0value, int col1value) {
    std::vector<int> c0v{col0value};
    std::vector<int> c1v{col1value};
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(c0v.data(), c0v.size() * sizeof(int));
    c1->append_numbers(c1v.data(), c1v.size() * sizeof(int));
    auto chunk = ChunkPtr(new Chunk({std::move(c0), std::move(c1)}, schema));
    chunk->set_slot_id_to_index(0, 0);
    chunk->set_slot_id_to_index(1, 1);
    return chunk;
}

TEST(HttpResultWriterTest, BasicJsonFormat) {
    // Mock all the necessary data structures
    RuntimeState dummy_state;
    SchemaPtr schema(new Schema());
    auto c0_field = std::make_shared<Field>(0, "c0", TYPE_INT, true);
    auto c1_field = std::make_shared<Field>(1, "c1", TYPE_INT, true);
    schema->append(c0_field);
    schema->append(c1_field);
    auto c0ref = std::make_unique<ColumnRef>(TYPE_INT_DESC, 0);
    auto c1ref = std::make_unique<ColumnRef>(TYPE_INT_DESC, 1);
    std::vector<std::unique_ptr<ExprContext>> managed_expr_ctxs;
    std::vector<ExprContext*> expr_ctxs;
    // create c0/c1 ExprContext
    managed_expr_ctxs.emplace_back(std::make_unique<ExprContext>(c0ref.get()));
    expr_ctxs.push_back(managed_expr_ctxs.back().get());
    managed_expr_ctxs.emplace_back(std::make_unique<ExprContext>(c1ref.get()));
    expr_ctxs.push_back(managed_expr_ctxs.back().get());
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &dummy_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &dummy_state));

    TUniqueId uuid(generate_uuid());
    RuntimeProfile dummy_profile{"dummy"};
    auto sinker = std::make_unique<BufferControlBlock>(uuid, 100 * 1024);

    // create the writer
    HttpResultWriter writer(sinker.get(), expr_ctxs, &dummy_profile, TResultSinkFormatType::type::JSON);
    writer.init(&dummy_state);

    // generate a chunk with [1,1], check the output json
    {
        auto chunk = create_chunk(schema, 1, 1);
        auto result = writer.process_chunk(chunk.get());
        EXPECT_TRUE(result.ok()) << result.status();
        auto resultPtrs = std::move(result.value());
        EXPECT_EQ(1L, resultPtrs.size());
        EXPECT_EQ(1L, resultPtrs[0]->result_batch.rows.size());
        EXPECT_EQ("{\"data\":[1,1]}\n", resultPtrs[0]->result_batch.rows[0]);
    }
    // generate a chunk with [2,1], check the output json
    {
        auto chunk = create_chunk(schema, 2, 1);
        auto result = writer.process_chunk(chunk.get());
        EXPECT_TRUE(result.ok()) << result.status();
        auto resultPtrs = std::move(result.value());
        EXPECT_EQ(1L, resultPtrs.size());
        EXPECT_EQ(1L, resultPtrs[0]->result_batch.rows.size());
        EXPECT_EQ("{\"data\":[2,1]}\n", resultPtrs[0]->result_batch.rows[0]);
    }
    // generate a chunk with reuse of the result columns
    // `SELECT count(*) as A, count(*) as B FROM t`
    {
        std::vector<int> c0v{10};
        auto c0 = Int32Column::create();
        c0->append_numbers(c0v.data(), c0v.size() * sizeof(int));
        auto chunk = ChunkPtr(new Chunk({c0->clone(), c0->clone()}, schema));
        chunk->set_slot_id_to_index(0, 0);
        chunk->set_slot_id_to_index(1, 1);
        auto result = writer.process_chunk(chunk.get());
        EXPECT_TRUE(result.ok()) << result.status();
        auto resultPtrs = std::move(result.value());
        EXPECT_EQ(1L, resultPtrs.size());
        EXPECT_EQ(1L, resultPtrs[0]->result_batch.rows.size());
        EXPECT_EQ("{\"data\":[10,10]}\n", resultPtrs[0]->result_batch.rows[0]);
    }
}

// Writes one chunk of BIGINT values through a JSON writer with the given batch limit and returns the rows of each
// batch it produces.
static std::vector<std::vector<std::string>> write_bigint_chunk(const std::vector<int64_t>& values,
                                                                size_t max_row_buffer_size) {
    RuntimeState state;
    ColumnRef ref(TYPE_BIGINT_DESC, 0);
    ExprContext ctx(&ref);
    std::vector<ExprContext*> ctxs{&ctx};
    EXPECT_OK(ExprExecutor::prepare(ctxs, &state));
    EXPECT_OK(ExprExecutor::open(ctxs, &state));

    RuntimeProfile profile{"dummy"};
    auto sinker = std::make_unique<BufferControlBlock>(TUniqueId(generate_uuid()), 100 * 1024);
    HttpResultWriter writer(sinker.get(), ctxs, &profile, TResultSinkFormatType::type::JSON, max_row_buffer_size);
    EXPECT_OK(writer.init(&state));

    auto column = Int64Column::create();
    column->append_numbers(values.data(), values.size() * sizeof(int64_t));
    Chunk chunk;
    chunk.append_column(std::move(column), 0);

    std::vector<std::vector<std::string>> batches;
    auto result = writer.process_chunk(&chunk);
    EXPECT_TRUE(result.ok()) << result.status();
    if (result.ok()) {
        for (const auto& batch : result.value()) {
            batches.push_back(batch->result_batch.rows);
        }
    }
    return batches;
}

static std::string json_row(int64_t value) {
    return "{\"data\":[" + std::to_string(value) + "]}\n";
}

TEST(HttpResultWriterTest, RolloverKeepsEveryRowInOrder) {
    const std::vector<int64_t> values{1, 2, 3, 4, 5, 6, 7};
    std::vector<std::string> expected;
    for (int64_t value : values) {
        expected.push_back(json_row(value));
    }
    // Each row is 13 bytes, so a 39-byte limit closes every batch before its third row.
    auto batches = write_bigint_chunk(values, 39);

    std::vector<size_t> batch_sizes;
    std::vector<std::string> rows;
    for (const auto& batch : batches) {
        batch_sizes.push_back(batch.size());
        rows.insert(rows.end(), batch.begin(), batch.end());
    }
    EXPECT_EQ((std::vector<size_t>{2, 2, 2, 1}), batch_sizes);
    EXPECT_EQ(expected, rows);
}

TEST(HttpResultWriterTest, OversizedRowFormsItsOwnBatch) {
    // A row larger than the limit is kept whole in a single batch, with no empty batch around it.
    auto batches = write_bigint_chunk({5}, 10);
    ASSERT_EQ(1, batches.size());
    EXPECT_EQ(std::vector<std::string>{json_row(5)}, batches[0]);
}

TEST(HttpResultWriterTest, OversizedRowBetweenSmallerRows) {
    // Small rows are 13 bytes and the minimum BIGINT row is 32, so with a 30-byte limit two small rows share a
    // batch, a third takes it past the limit, and the large row is alone between its neighbours.
    const int64_t large = std::numeric_limits<int64_t>::min();
    auto batches = write_bigint_chunk({1, 2, large, 3, 4, 5, 6}, 30);
    const std::vector<std::vector<std::string>> expected{
            {json_row(1), json_row(2)}, {json_row(large)}, {json_row(3), json_row(4)}, {json_row(5), json_row(6)}};
    EXPECT_EQ(expected, batches);
}
} // namespace starrocks
