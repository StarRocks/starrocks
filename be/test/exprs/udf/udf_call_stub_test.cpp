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

#include "exprs/udf/udf_call_stub.h"

#include <arrow/array.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <arrow/util/byte_size.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exprs/function_context.h"
#include "types/type_descriptor.h"

namespace starrocks {

namespace {

// Returns its input, and records the most calls that were inside do_evaluate of one stub at once.
class EchoArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    EchoArrowFuncCallStub(FunctionContext* ctx, std::atomic<int>* max_in_flight_per_stub,
                          std::atomic<int>* max_in_flight_total, std::atomic<int>* in_flight_total)
            : AbstractArrowFuncCallStub(ctx),
              _max_in_flight_per_stub(max_in_flight_per_stub),
              _max_in_flight_total(max_in_flight_total),
              _in_flight_total(in_flight_total) {}

protected:
    StatusOr<std::shared_ptr<RecordBatch>> do_evaluate(RecordBatch&& batch) override {
        record_max(_max_in_flight_per_stub, ++_in_flight);
        record_max(_max_in_flight_total, ++*_in_flight_total);
        // Widen the window so that overlapping calls are observed.
        std::this_thread::sleep_for(std::chrono::microseconds(200));
        auto result = arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), batch.columns());
        --*_in_flight_total;
        --_in_flight;
        return result;
    }

private:
    static void record_max(std::atomic<int>* max, int now) {
        int prev = max->load();
        while (now > prev && !max->compare_exchange_weak(prev, now)) {
        }
    }

    std::atomic<int> _in_flight{0};
    std::atomic<int>* _max_in_flight_per_stub;
    std::atomic<int>* _max_in_flight_total;
    std::atomic<int>* _in_flight_total;
};

// Returns its first argument, a slice of the chunk's, and records the rows and the bytes of each call; takes at most
// 1 KiB of arguments per call.
class SplittingArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    explicit SplittingArrowFuncCallStub(FunctionContext* ctx) : AbstractArrowFuncCallStub(ctx) {}

    struct Call {
        int64_t rows;
        int64_t bytes;
    };
    std::vector<Call> calls;

protected:
    size_t max_batch_bytes() const override { return 1024; }

    StatusOr<std::shared_ptr<RecordBatch>> do_evaluate(RecordBatch&& batch) override {
        calls.push_back({batch.num_rows(), arrow::util::ReferencedBufferSize(batch).ValueOrDie()});
        return arrow::RecordBatch::Make(arrow::schema({batch.schema()->field(0)}), batch.num_rows(), {batch.column(0)});
    }
};

// Returns one value fewer than the rows it is given.
class ShortResultArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    explicit ShortResultArrowFuncCallStub(FunctionContext* ctx) : AbstractArrowFuncCallStub(ctx) {}

protected:
    StatusOr<std::shared_ptr<RecordBatch>> do_evaluate(RecordBatch&& batch) override {
        return batch.Slice(0, batch.num_rows() - 1);
    }
};

// Answers every call with an Arrow NullArray, in calls of at most 64 bytes of arguments.
class NullResultArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    explicit NullResultArrowFuncCallStub(FunctionContext* ctx) : AbstractArrowFuncCallStub(ctx) {}

    size_t num_calls = 0;

protected:
    size_t max_batch_bytes() const override { return 64; }

    StatusOr<std::shared_ptr<RecordBatch>> do_evaluate(RecordBatch&& batch) override {
        ++num_calls;
        return arrow::RecordBatch::Make(arrow::schema({arrow::field("result", arrow::null())}), batch.num_rows(),
                                        {std::make_shared<arrow::NullArray>(batch.num_rows())});
    }
};

struct EchoStubFactory {
    std::unique_ptr<FunctionContext> ctx{
            FunctionContext::create_test_context({TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor(TYPE_BIGINT))};
    std::atomic<int> max_in_flight_per_stub{0};
    std::atomic<int> max_in_flight_total{0};
    std::atomic<int> in_flight_total{0};

    UDFCallStubPool::StubBuilder builder() {
        return [this]() -> std::unique_ptr<UDFCallStub> {
            return std::make_unique<EchoArrowFuncCallStub>(ctx.get(), &max_in_flight_per_stub, &max_in_flight_total,
                                                           &in_flight_total);
        };
    }
};

ColumnPtr make_bigint_column(int64_t start, size_t num_rows) {
    auto column = Int64Column::create();
    for (size_t i = 0; i < num_rows; ++i) {
        column->append(start + static_cast<int64_t>(i));
    }
    return column;
}

void assert_echoed(const ColumnPtr& result, int64_t start, size_t num_rows) {
    ASSERT_EQ(num_rows, result->size());
    const auto* data = down_cast<const Int64Column*>(ColumnHelper::get_data_column(result.get()));
    for (size_t i = 0; i < num_rows; ++i) {
        ASSERT_FALSE(result->is_null(i));
        ASSERT_EQ(start + static_cast<int64_t>(i), data->get_data()[i]);
    }
}

} // namespace

// A result value the return type cannot hold, such as a string longer than the longest VARCHAR, is NULL, as the
// same value from a builtin function is; it was the type's default value (an empty string).
TEST(ArrowFuncCallStubTest, ValueTooLongForTheReturnTypeIsNull) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context(
            {TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH)},
            TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH)));
    std::atomic<int> unused[3];
    EchoArrowFuncCallStub stub(ctx.get(), &unused[0], &unused[1], &unused[2]);

    auto input = BinaryColumn::create();
    input->append(Slice("short"));
    std::string too_long(TypeDescriptor::MAX_VARCHAR_LENGTH + 1, 'x');
    input->append(Slice(too_long));
    input->append(Slice(""));
    ASSIGN_OR_ABORT(auto result, stub.evaluate({input}, 3));

    ASSERT_EQ(3, result->size());
    ASSERT_EQ("'short'", result->debug_item(0));
    ASSERT_TRUE(result->is_null(1));
    ASSERT_FALSE(result->is_null(2));
    ASSERT_EQ("''", result->debug_item(2));
}

// A chunk with more arguments than one call takes is passed in slices of rows, each at most max_batch_bytes() of Arrow
// buffers or a single row, and the results of the slices are put together in order.
TEST(ArrowFuncCallStubTest, LargeChunkIsPassedInSlices) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context(
            {TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH), TypeDescriptor(TYPE_BIGINT)},
            TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH)));
    SplittingArrowFuncCallStub stub(ctx.get());
    const size_t rows = 1000;
    auto strings = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    for (size_t i = 0; i < rows; ++i) {
        if (i % 7 == 3) {
            strings->append_nulls(1);
        } else {
            // Row 501 alone takes more than one call can.
            std::string value(i == 501 ? 2000 : i % 50, static_cast<char>('a' + i % 26));
            strings->append_datum(Datum(Slice(value)));
        }
    }
    Columns args{strings, make_bigint_column(0, rows)};
    ASSIGN_OR_ABORT(auto result, stub.evaluate(args, rows));

    ASSERT_EQ(rows, result->size());
    for (size_t i = 0; i < rows; ++i) {
        ASSERT_EQ(strings->debug_item(i), result->debug_item(i)) << i;
    }
    ASSERT_GT(stub.calls.size(), 2);
    size_t total = 0;
    bool alone = false;
    for (const auto& call : stub.calls) {
        ASSERT_TRUE(call.rows == 1 || call.bytes <= 1024) << call.rows << " rows, " << call.bytes << " bytes";
        alone |= call.rows == 1 && call.bytes > 1024;
        total += call.rows;
    }
    ASSERT_TRUE(alone);
    ASSERT_EQ(rows, total);
}

// A result must have one value per row: it is appended to the results of the earlier calls.
TEST(ArrowFuncCallStubTest, ResultWithWrongRowCountFails) {
    std::unique_ptr<FunctionContext> ctx(
            FunctionContext::create_test_context({TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor(TYPE_BIGINT)));
    ShortResultArrowFuncCallStub stub(ctx.get());
    auto result = stub.evaluate({make_bigint_column(0, 10)}, 10);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().message().find("expect 10 rows but found 9") != std::string::npos) << result.status();
}

// A NULL result of a later call is appended after the results of the earlier calls.
TEST(ArrowFuncCallStubTest, NullResultsOfSlicesAreAppended) {
    std::unique_ptr<FunctionContext> ctx(
            FunctionContext::create_test_context({TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor(TYPE_BIGINT)));
    NullResultArrowFuncCallStub stub(ctx.get());
    const size_t rows = 1000;
    ASSIGN_OR_ABORT(auto result, stub.evaluate({make_bigint_column(0, rows)}, rows));
    ASSERT_GT(stub.num_calls, 2);
    ASSERT_EQ(rows, result->size());
    for (size_t i = 0; i < rows; ++i) {
        ASSERT_TRUE(result->is_null(i)) << i;
    }
}

// The stub is pooled across ExprContext clones, so it must not depend on the FunctionContext it was
// built from: a scan data source frees its cloned conjunct contexts while the stub stays pooled.
TEST(ArrowFuncCallStubTest, OutlivesFunctionContext) {
    EchoStubFactory factory;
    auto stub = factory.builder()();
    factory.ctx.reset();

    ASSIGN_OR_ABORT(auto result, stub->evaluate({make_bigint_column(100, 16)}, 16));
    assert_echoed(result, 100, 16);
}

TEST(UDFCallStubPoolTest, SequentialCallsReuseOneStub) {
    EchoStubFactory factory;
    UDFCallStubPool pool;
    for (int i = 0; i < 10; ++i) {
        ASSIGN_OR_ABORT(auto result, pool.evaluate(factory.builder(), {make_bigint_column(i * 100, 8)}, 8));
        assert_echoed(result, i * 100, 8);
    }
    ASSERT_EQ(1, pool.num_built());
    ASSERT_EQ(1, pool.num_idle());
}

// A pipeline driver's scan IO tasks run on different threads and evaluate the same conjunct: they
// must each get a stub of their own, run in parallel, and each see its own batch's reply.
TEST(UDFCallStubPoolTest, ConcurrentCallsUseSeparateStubs) {
    EchoStubFactory factory;
    UDFCallStubPool pool;

    constexpr int kThreads = 8;
    constexpr int kCallsPerThread = 50;
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kCallsPerThread; ++i) {
                int64_t start = (t * kCallsPerThread + i) * 1000L;
                size_t num_rows = 1 + (t * 7 + i) % 64;
                auto result = pool.evaluate(factory.builder(), {make_bigint_column(start, num_rows)}, num_rows);
                if (!result.ok() || result.value()->size() != num_rows) {
                    ++failures;
                    continue;
                }
                const auto* data = down_cast<const Int64Column*>(ColumnHelper::get_data_column(result.value().get()));
                if (data->get_data()[0] != start || data->get_data()[num_rows - 1] != start + num_rows - 1) {
                    ++failures;
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    ASSERT_EQ(0, failures.load());
    // No stub is ever used by two calls at once ...
    ASSERT_EQ(1, factory.max_in_flight_per_stub.load());
    // ... yet calls did run in parallel, on more than one stub, never more than there were callers.
    ASSERT_GT(factory.max_in_flight_total.load(), 1);
    ASSERT_GT(pool.num_built(), 1);
    ASSERT_LE(pool.num_built(), kThreads);
    ASSERT_EQ(pool.num_built(), pool.num_idle());
}

// A stub stays on the workers of the driver that built it, so a driver must build its own stubs
// instead of taking idle ones another driver built.
TEST(UDFCallStubPoolTest, DriversDoNotShareStubs) {
    EchoStubFactory factory;
    DriverUDFCallStubPools pools;
    std::vector<int32_t> built_for;
    auto build = [&](int32_t driver_id) {
        built_for.push_back(driver_id);
        return factory.builder()();
    };

    for (int i = 0; i < 3; ++i) {
        ASSIGN_OR_ABORT(auto result, pools.evaluate(0, build, {make_bigint_column(i * 100, 8)}, 8));
        assert_echoed(result, i * 100, 8);
    }
    ASSIGN_OR_ABORT(auto result, pools.evaluate(1, build, {make_bigint_column(1000, 8)}, 8));
    assert_echoed(result, 1000, 8);

    ASSERT_EQ((std::vector<int32_t>{0, 1}), built_for);
    ASSERT_EQ(1, pools.pool(0)->num_built());
    ASSERT_EQ(1, pools.pool(0)->num_idle());
    ASSERT_EQ(1, pools.pool(1)->num_built());
    ASSERT_EQ(nullptr, pools.pool(2));
}

// A failed call may leave an unread reply on the stub's stream; the next call must not inherit it.
TEST(UDFCallStubPoolTest, FailedStubIsNotReused) {
    UDFCallStubPool pool;
    int builds = 0;
    auto failing = [&]() -> std::unique_ptr<UDFCallStub> {
        ++builds;
        return create_error_call_stub(Status::InternalError("worker died"));
    };
    for (int i = 0; i < 3; ++i) {
        auto result = pool.evaluate(failing, {make_bigint_column(0, 4)}, 4);
        ASSERT_FALSE(result.ok());
        ASSERT_EQ(0, pool.num_idle());
    }
    ASSERT_EQ(3, builds);
    ASSERT_EQ(3, pool.num_built());

    EchoStubFactory factory;
    ASSIGN_OR_ABORT(auto result, pool.evaluate(factory.builder(), {make_bigint_column(7, 4)}, 4));
    assert_echoed(result, 7, 4);
    ASSERT_EQ(1, pool.num_idle());
}

} // namespace starrocks
