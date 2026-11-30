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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <iterator>
#include <limits>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "column/array_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/column_visitor_adapter.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exec/sorting/merge.h"
#include "exec/sorting/sorting.h"
#include "exec/spill/executor.h"
#include "exec/spill/input_stream_internal.h"
#include "exec/spill/log_block_manager.h"
#include "exec/spill/mem_table.h"
#include "exec/spill/spill_components.h"
#include "exec/spill/spiller.h"
#include "exec/spill/spiller.hpp"
#include "exec/spill/spiller_factory.h"
#include "exec/workgroup/scan_task_queue.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "fs/fs.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "storage/olap_define.h"
#include "testutil/assert.h"
#include "types/logical_type.h"
#include "util/defer_op.h"
#include "util/hash_util.hpp"
#include "util/runtime_profile.h"
#include "util/uid_util.h"

namespace starrocks::vectorized {
class TExprBuilder {
public:
    TExprBuilder& operator<<(const LogicalType& slot_type) {
        TExpr expr;
        TExprNode node;
        node.__set_node_type(TExprNodeType::SLOT_REF);
        TTypeDesc tdesc;
        TTypeNode ttpe;
        TScalarType scalar_tp;
        scalar_tp.type = to_thrift(slot_type);
        scalar_tp.__set_len(200);
        scalar_tp.__set_precision(27);
        scalar_tp.__set_scale(9);
        ttpe.__set_scalar_type(scalar_tp);
        ttpe.type = TTypeNodeType::SCALAR;
        tdesc.types.push_back(std::move(ttpe));
        node.__set_type(tdesc);
        TSlotRef slot_ref;
        slot_ref.__set_tuple_id(tuple_id);
        slot_ref.__set_slot_id(column_id++);
        node.__set_slot_ref(slot_ref);
        expr.nodes.push_back(std::move(node));
        res.push_back(expr);
        return *this;
    }
    std::vector<TExpr> get_res() { return res; }

private:
    const int tuple_id = 0;
    int column_id = 0;
    std::vector<TExpr> res;
};

class ColumnFiller : public ColumnVisitorMutableAdapter<ColumnFiller> {
public:
    const size_t append_size = 4096;

    ColumnFiller() : ColumnVisitorMutableAdapter(this) {}

    template <typename T>
    Status do_visit(T* column) {
        column->append_default(append_size);
        return Status::OK();
    }

    Status do_visit(NullableColumn* column) {
        RETURN_IF_ERROR(fill(column->null_column_raw_ptr()));
        RETURN_IF_ERROR(column->data_column_raw_ptr()->accept_mutable(this));
        return Status::OK();
    }

    Status fill(NullColumn* column) {
        auto& container = column->get_data();
        container.resize(append_size);
        std::generate(container.begin(), container.end(), []() { return rand() % 2; });
        return Status::OK();
    }

    template <typename T>
    Status do_visit(FixedLengthColumnBase<T>* column) {
        auto& container = column->get_data();
        container.resize(append_size);
        std::generate(container.begin(), container.end(), []() { return rand(); });
        return Status::OK();
    }
};

class RandomChunkBuilder {
public:
    ColumnFiller filler;
    ChunkPtr gen(const std::vector<ExprContext*>& ctxs, const std::vector<bool>& nullable) {
        ChunkPtr chunk = std::make_shared<Chunk>();
        for (size_t i = 0; i < ctxs.size(); ++i) {
            auto ctx = ctxs[i];
            CHECK(ctx->root()->is_slotref());
            auto ref = ctx->root()->get_column_ref();
            auto col = ColumnHelper::create_column(ctx->root()->type(), nullable[i]);
            CHECK(col->accept_mutable(&filler).ok());
            chunk->append_column(std::move(col), ref->slot_id());
        }
        return chunk;
    }
};

struct SyncExecutor {
    static Status submit(workgroup::ScanTask task) {
        do {
            task.run();
        } while (!task.is_finished());
        return Status::OK();
    }
    static void force_submit(workgroup::ScanTask task) { (void)submit(std::move(task)); }
};

struct ASyncExecutor {
    using ExecFunction = std::function<void(workgroup::YieldContext&)>;

    static std::vector<std::future<void>> _futures;
    static Status submit(workgroup::ScanTask task) {
        _futures.emplace_back(std::async([task = std::move(task)]() mutable {
            do {
                task.run();
            } while (!task.is_finished());
        }));
        return Status::OK();
    }
    static void force_submit(workgroup::ScanTask task) { (void)submit(std::move(task)); }

    static void join() {
        for (auto& future : _futures) {
            future.get();
        }
    }
};
std::vector<std::future<void>> ASyncExecutor::_futures;

class BlockHoleOutputStream final : public spill::SpillOutputDataStream {
public:
    Status append(RuntimeState* state, const std::vector<Slice>& data, size_t total_write_size,
                  size_t write_num_rows) override {
        _write_total_size += total_write_size;
        return Status::OK();
    }
    Status flush() override { return Status::OK(); }
    bool is_remote() const override { return false; }
    const size_t total_size() const { return _write_total_size; }

private:
    size_t _write_total_size{};
};

using SpillProcessMetrics = spill::SpillProcessMetrics;
using EmptyMemGuard = spill::EmptyMemGuard;
using SpilledOptions = spill::SpilledOptions;

class SpillTest : public ::testing::Test {
public:
    void SetUp() override {
        TUniqueId dummy_query_id = generate_uuid();
        auto path = config::storage_root_path + "/spill_test_data/" + print_id(dummy_query_id);
        auto fs = FileSystem::Default();
        ASSERT_OK(fs->create_dir_recursive(path));
        LOG(WARNING) << "TRACE:" << path;
        dummy_dir_mgr = std::make_unique<spill::DirManager>();
        ASSERT_OK(dummy_dir_mgr->init(path));

        dummy_block_mgr = std::make_unique<spill::LogBlockManager>(dummy_query_id, dummy_dir_mgr.get());

        dummy_rt_st.set_chunk_size(config::vector_chunk_size);

        metrics = SpillProcessMetrics(&dummy_profile, &spill_bytes);
    }
    void TearDown() override {}
    std::unique_ptr<spill::DirManager> dummy_dir_mgr;
    std::unique_ptr<spill::LogBlockManager> dummy_block_mgr;
    RuntimeState dummy_rt_st;
    RuntimeProfile dummy_profile{"dummy"};
    std::vector<std::string> clean_up;
    std::atomic_int64_t spill_bytes;
    SpillProcessMetrics metrics;
};

struct SpillTestContext {
    ObjectPool pool;
    // partition nums
    size_t partition_nums = 1;
    // partition exprs
    std::vector<ExprContext*> parition_exprs;
    //
    SortExecExprs sort_exprs;
    //
    SortDescs sort_descs;
};

StatusOr<SpillTestContext*> no_partition_context(ObjectPool* pool, RuntimeState* runtime_state,
                                                 const std::vector<TExpr>& order_bys, std::vector<TExpr>& tuple) {
    auto context = pool->add(new SpillTestContext());
    context->partition_nums = 1;
    //
    if (!order_bys.empty()) {
        RETURN_IF_ERROR(context->sort_exprs.init(order_bys, &tuple, &context->pool, runtime_state));
        RETURN_IF_ERROR(context->sort_exprs.prepare(runtime_state, {}, {}));
        RETURN_IF_ERROR(context->sort_exprs.open(runtime_state));
    }

    //
    std::vector<bool> ascs(order_bys.size());
    std::fill_n(ascs.begin(), order_bys.size(), true);
    std::vector<bool> null_firsts(order_bys.size());
    std::fill_n(null_firsts.begin(), order_bys.size(), true);
    context->sort_descs = {ascs, null_firsts};

    return context;
}

template <class Writer, class Reader>
struct SpillerCaller {
    SpillerCaller(spill::Spiller* spiller) : _spiller(spiller) {}

    template <class TaskExecutor, class MemGuard>
    Status spill(RuntimeState* state, const ChunkPtr& chunk, MemGuard&& guard) {
        if (_spiller->_chunk_builder.chunk_schema()->empty()) {
            _spiller->_chunk_builder.chunk_schema()->set_schema(chunk);
            RETURN_IF_ERROR(_spiller->_serde->prepare());
        }
        auto writer = _spiller->_writer->as<Writer>();
        return writer->template spill<TaskExecutor>(state, chunk, std::forward<MemGuard>(guard));
    }

    template <class TaskExecutor, class MemGuard>
    Status flush(RuntimeState* state, MemGuard&& guard) {
        auto writer = _spiller->_writer->as<Writer>();
        return writer->template flush<TaskExecutor>(state, std::forward<MemGuard>(guard));
    }

    template <class TaskExecutor, class MemGuard>
    StatusOr<ChunkPtr> restore(RuntimeState* state, MemGuard&& guard) {
        return _spiller->_reader->restore<TaskExecutor>(state, std::forward<MemGuard>(guard));
    }

    template <class TaskExecutor, class MemGuard>
    Status trigger_restore(RuntimeState* state, MemGuard&& guard) {
        if (!acquire_once) {
            acquire_once = true;
            RETURN_IF_ERROR(_spiller->_acquire_input_stream(state));
        }
        return _spiller->_reader->trigger_restore<TaskExecutor>(state, std::forward<MemGuard>(guard));
    }

    bool acquire_once = false;
    spill::Spiller* _spiller;
};

TEST_F(SpillTest, unsorted_process) {
    ObjectPool pool;

    // order by id_int
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_by_slots = order_by_slots_builder.get_res();
    // full data id_int, id_smallint
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();

    auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

    // create chunk
    RandomChunkBuilder chunk_builder;

    // create spilled factory
    // auto factory_options = SpilledFactoryOptions(ctx->partition_nums, ctx->parition_exprs, ctx->sort_exprs, ctx->sort_descs, false);
    auto factory = spill::make_spilled_factory();

    // create spiller
    SpilledOptions spill_options;
    // 4 buffer chunk
    spill_options.mem_table_pool_size = 4;
    // file size: 1M
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    // spill format type
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;

    spill_options.block_manager = dummy_block_mgr.get();

    auto chunk_empty = chunk_builder.gen(tuple, nullables);

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    size_t test_loop = 1024;
    std::vector<ChunkPtr> holder;
    {
        for (size_t i = 0; i < test_loop; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
            ASSERT_OK(spiller->_spilled_task_status);
            holder.push_back(chunk);
        }
        ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
    }
    size_t input_rows = 0;
    for (const auto& chunk : holder) {
        input_rows += chunk->num_rows();
    }

    // test restore
    {
        std::vector<ChunkPtr> restored;
        ASSERT_OK(caller.trigger_restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
        for (size_t i = 0; i < test_loop; ++i) {
            auto chunk_st = caller.restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{});
            ASSERT_OK(chunk_st.status());
            ASSERT_OK(spiller->_spilled_task_status);
            if (chunk_st.value() != nullptr) {
                restored.emplace_back(std::move(chunk_st.value()));
            }
        }

        auto chunk_st = caller.restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{});
        ASSERT_TRUE(chunk_st.status().is_end_of_file());

        size_t output_rows = 0;
        for (const auto& chunk : restored) {
            output_rows += chunk->num_rows();
        }
        ASSERT_EQ(input_rows, output_rows);
    }

    // test 2
    {
        for (size_t i = 0; i < test_loop; ++i) {
            if (!spiller->is_full()) {
                auto chunk = chunk_builder.gen(tuple, nullables);
                ASSERT_OK(caller.spill<ASyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
                ASSERT_OK(spiller->_spilled_task_status);
            }
        }
        ASyncExecutor::join();
    }

    {
        // dummy_rt_st
        // test schedule_mem_table_flush
        size_t max_buffer_size = 1024 * 1024 * 1024;
        std::shared_ptr<spill::SpillableMemTable> mem_table =
                std::make_shared<spill::UnorderedMemTable>(&dummy_rt_st, max_buffer_size, nullptr, spiller.get());
        std::vector<ChunkPtr> input;
        for (size_t i = 0; i < 500; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            input.emplace_back(chunk->clone_unique());
            ASSERT_OK(mem_table->append(std::move(chunk)));
        }
        ASSERT_OK(mem_table->done());
        //
        auto output = std::make_shared<BlockHoleOutputStream>();
        workgroup::YieldContext yield_ctx;
        yield_ctx.task_context_data = std::make_shared<spill::SpillIOTaskContext>();
        do {
            yield_ctx.time_spent_ns = 0;
            yield_ctx.need_yield = false;
            ASSERT_OK(mem_table->finalize(yield_ctx, output));
        } while (yield_ctx.need_yield);
    }
}

struct FailedGuard {
    bool scoped_begin() const { return false; }
    void scoped_end() const {}
};

TEST_F(SpillTest, yield_with_failed_guard) {
    ObjectPool pool;
    // order by id_int
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_by_slots = order_by_slots_builder.get_res();
    // full data id_int, id_smallint
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();

    auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

    // create chunk
    RandomChunkBuilder chunk_builder;

    // create spilled factory
    // auto factory_options = SpilledFactoryOptions(ctx->partition_nums, ctx->parition_exprs, ctx->sort_exprs, ctx->sort_descs, false);
    auto factory = spill::make_spilled_factory();

    // create spiller
    SpilledOptions spill_options;
    // 4 buffer chunk
    spill_options.mem_table_pool_size = 4;
    // file size: 1M
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    // spill format type
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;

    spill_options.block_manager = dummy_block_mgr.get();

    auto chunk_empty = chunk_builder.gen(tuple, nullables);

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    size_t test_loop = 1024;
    std::vector<ChunkPtr> holder;
    {
        for (size_t i = 0; i < test_loop; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
            ASSERT_OK(spiller->_spilled_task_status);
            holder.push_back(chunk);
        }
        ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, FailedGuard{}));
    }
}

TEST_F(SpillTest, order_by_process) {
    ObjectPool pool;
    // order by id_int
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_by_slots = order_by_slots_builder.get_res();
    // full data id_int, id_smallint
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();

    auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

    // create chunk
    RandomChunkBuilder chunk_builder;

    // create spilled factory
    auto factory = spill::make_spilled_factory();

    // create spiller
    SpilledOptions spill_options(&ctx->sort_exprs, &ctx->sort_descs);
    // 4 buffer chunk
    spill_options.mem_table_pool_size = 2;
    // file size: 1M
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    // spill format type
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    // enable compaction for spill
    spill_options.enable_block_compaction = true;

    spill_options.block_manager = dummy_block_mgr.get();

    auto chunk_empty = chunk_builder.gen(tuple, nullables);

    // Test 1
    {
        auto spiller = factory->create(spill_options);
        spiller->set_metrics(metrics);
        SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
        ASSERT_OK(spiller->prepare(&dummy_rt_st));

        size_t test_loop = 1024;
        std::vector<ChunkPtr> holder;
        size_t contain_rows = 0;
        {
            for (size_t i = 0; i < test_loop; ++i) {
                auto chunk = chunk_builder.gen(tuple, nullables);
                ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
                ASSERT_OK(spiller->_spilled_task_status);
                holder.push_back(chunk);
                contain_rows += chunk->num_rows();
            }
            ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
        }

        std::vector<ChunkPtr> restored;
        size_t restored_rows = 0;
        {
            ASSERT_OK(caller.trigger_restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
            ASSERT_TRUE(caller._spiller->has_output_data());
            for (size_t i = 0; i < test_loop; ++i) {
                auto chunk_st = caller.restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{});
                ASSERT_OK(chunk_st.status());
                ASSERT_OK(spiller->_spilled_task_status);
                if (chunk_st.value() != nullptr) {
                    LOG(INFO) << "restored:" << chunk_st.value()->num_rows();
                    restored_rows += chunk_st.value()->num_rows();
                    restored.emplace_back(std::move(chunk_st.value()));
                }
            }

            auto chunk_st = caller.restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{});
            ASSERT_TRUE(chunk_st.status().is_end_of_file());
        }
        ASSERT_EQ(contain_rows, restored_rows);
        ASSERT_GT(metrics.compact_count->value(), 0);
    }
}

TEST_F(SpillTest, partition_process) {
    ObjectPool pool;

    // order by id_int
    // full data id_int, id_smallint
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, {}, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();
    (void)ctx;

    std::vector<ExprContext*> tuple;
    ASSERT_OK(Expr::create_expr_trees(&pool, tuple_slots, &tuple, &dummy_rt_st));

    // create chunk
    RandomChunkBuilder chunk_builder;

    // create spilled factory
    // auto factory_options = SpilledFactoryOptions(ctx->partition_nums, ctx->parition_exprs, ctx->sort_exprs, ctx->sort_descs, false);
    auto factory = spill::make_spilled_factory();

    // create spiller
    SpilledOptions spill_options(4);
    // 4 buffer chunk
    spill_options.mem_table_pool_size = 1;
    // file size: 1M
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    // spill format type
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;

    spill_options.block_manager = dummy_block_mgr.get();

    auto chunk_empty = chunk_builder.gen(tuple, nullables);

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::PartitionedSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    size_t test_loop = 1024;
    std::vector<ChunkPtr> holder;
    {
        for (size_t i = 0; i < test_loop; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            auto hash_column = spill::SpillHashColumn::create(chunk->num_rows());
            chunk->append_column(std::move(hash_column), -1);
            ASSERT_OK(spiller->spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
            ASSERT_OK(spiller->_spilled_task_status);
            holder.push_back(chunk);
        }
        ASSERT_OK(spiller->flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
    }

    {
        for (size_t i = 0; i < test_loop; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            auto hash_column = spill::SpillHashColumn::create(chunk->num_rows());
            chunk->append_column(std::move(hash_column), -1);
            ASSERT_OK(spiller->spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
            ASSERT_OK(spiller->_spilled_task_status);
            holder.push_back(chunk);
        }
        ASSERT_OK(spiller->flush<SyncExecutor>(&dummy_rt_st, FailedGuard{}));
    }
}

// The partitionwise aggregation fallback must do more than accept a MAP at prepare time:
// force real partition flushes and read the blocks back with the same transient partition
// readers used by the operator. MAP and MAP nested inside ARRAY/STRUCT cannot be compared
// by a sort, so check every restored value by its independent row id instead of sorting it.
TEST_F(SpillTest, partitioned_map_roundtrip) {
    const auto map_type = TypeDescriptor::create_map_type(TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT));
    const std::vector<TypeDescriptor> key_types = {
            map_type, TypeDescriptor::create_array_type(map_type),
            TypeDescriptor::create_struct_type({"tag", "attributes"}, {TypeDescriptor(TYPE_INT), map_type})};
    constexpr int kChunks = 12;
    constexpr int kRowsPerChunk = 64;
    constexpr int kRows = kChunks * kRowsPerChunk;
    std::vector<std::vector<std::string>> expected(kRows);

    SpilledOptions options(4);
    options.mem_table_pool_size = 1;
    options.spill_mem_table_bytes_size = 1024;
    options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    options.block_manager = dummy_block_mgr.get();
    options.splittable = false;
    auto factory = spill::make_spilled_factory();
    auto spiller = factory->create(options);
    spiller->set_metrics(metrics);
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    for (int batch = 0; batch < kChunks; ++batch) {
        auto chunk = std::make_shared<Chunk>();
        for (int column = 0; column < key_types.size(); ++column) {
            chunk->append_column(ColumnHelper::create_column(key_types[column], true), column);
        }
        chunk->append_column(Int32Column::create(), 3);
        chunk->append_column(Int64Column::create(), 4);
        for (int row = 0; row < kRowsPerChunk; ++row) {
            const int32_t id = batch * kRowsPerChunk + row;
            const int32_t group = id % 31;
            DatumMap map;
            if (group % 5 != 0) {
                map.emplace(group, group + 1);
                map.emplace(group + 100, group % 3 == 0 ? Datum{} : Datum(group * 2));
            }
            const Datum map_value = group % 7 == 0 ? Datum{} : Datum(map);
            chunk->get_column_raw_ptr_by_slot_id(0)->append_datum(map_value);
            chunk->get_column_raw_ptr_by_slot_id(1)->append_datum(DatumArray{map_value, DatumMap{}});
            chunk->get_column_raw_ptr_by_slot_id(2)->append_datum(DatumStruct{group, map_value});
            chunk->get_column_raw_ptr_by_slot_id(3)->append_datum(id);
            chunk->get_column_raw_ptr_by_slot_id(4)->append_datum(int64_t(id) * 13);
            for (int column = 0; column < 3; ++column) {
                expected[id].push_back(chunk->get_column_by_slot_id(column)->debug_item(row));
            }
        }
        auto hash = spill::SpillHashColumn::create(kRowsPerChunk, HashUtil::FNV_SEED);
        for (int column = 0; column < 3; ++column) {
            chunk->get_column_by_slot_id(column)->fnv_hash(hash->get_data().data(), 0, kRowsPerChunk);
        }
        chunk->append_column(std::move(hash), Chunk::HASH_AGG_SPILL_HASH_SLOT_ID);
        ASSERT_OK(spiller->spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
        ASSERT_OK(spiller->task_status());
    }
    ASSERT_OK(spiller->flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
    ASSERT_OK(spiller->task_status());
    ASSERT_GT(metrics.local_flush_bytes->value(), 0) << "the test must write blocks, not read only in-memory rows";

    std::vector<const SpillPartitionInfo*> partitions;
    spiller->get_all_partitions(&partitions);
    ASSERT_EQ(4, partitions.size());
    std::vector<bool> seen(kRows, false);
    size_t restored_rows = 0;
    for (auto& reader : spiller->get_partition_spill_readers(partitions)) {
        ASSERT_OK(reader->trigger_restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
        bool eof = false;
        // Bound the loop so a missing EOF becomes a test failure instead of a hang.
        for (int attempt = 0; attempt < kRows + kChunks; ++attempt) {
            auto result = reader->restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{});
            if (result.status().is_end_of_file()) {
                eof = true;
                break;
            }
            ASSERT_OK(result.status());
            ASSERT_NE(nullptr, result.value());
            const auto& chunk = result.value();
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                const int32_t id = chunk->get_column_by_slot_id(3)->get(row).get_int32();
                ASSERT_GE(id, 0);
                ASSERT_LT(id, kRows);
                ASSERT_FALSE(seen[id]) << "duplicate restored row " << id;
                seen[id] = true;
                for (int column = 0; column < 3; ++column) {
                    EXPECT_EQ(expected[id][column], chunk->get_column_by_slot_id(column)->debug_item(row));
                }
                EXPECT_EQ(int64_t(id) * 13, chunk->get_column_by_slot_id(4)->get(row).get_int64());
                ++restored_rows;
            }
        }
        ASSERT_TRUE(eof);
    }
    EXPECT_EQ(kRows, restored_rows);
    EXPECT_TRUE(std::all_of(seen.begin(), seen.end(), [](bool value) { return value; }));
    EXPECT_GT(metrics.local_restore_bytes->value(), 0);
    EXPECT_GT(metrics.local_read_io_count->value(), 0);
}

struct PredoSyncExecutor {
    static std::function<void()> predo;
    static Status submit(workgroup::ScanTask task) {
        do {
            predo();
            task.run();
        } while (!task.is_finished());
        return Status::OK();
    }
    static void force_submit(workgroup::ScanTask task) { (void)submit(std::move(task)); }
};
std::function<void()> PredoSyncExecutor::predo;

TEST_F(SpillTest, partition_yield_with_failed) {
    ObjectPool pool;

    // order by id_int
    // full data id_int, id_smallint
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, {}, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();
    (void)ctx;

    std::vector<ExprContext*> tuple;
    ASSERT_OK(Expr::create_expr_trees(&pool, tuple_slots, &tuple, &dummy_rt_st));

    // create chunk
    RandomChunkBuilder chunk_builder;

    // create spilled factory
    // auto factory_options = SpilledFactoryOptions(ctx->partition_nums, ctx->parition_exprs, ctx->sort_exprs, ctx->sort_descs, false);
    auto factory = spill::make_spilled_factory();

    // create spiller
    SpilledOptions spill_options(4);
    // 4 buffer chunk
    spill_options.mem_table_pool_size = 1;
    // file size: 1M
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    // spill format type
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;

    spill_options.block_manager = dummy_block_mgr.get();

    auto chunk_empty = chunk_builder.gen(tuple, nullables);

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::PartitionedSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    size_t test_loop = 1024;
    std::vector<ChunkPtr> holder;
    {
        for (size_t i = 0; i < test_loop; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            auto hash_column = spill::SpillHashColumn::create(chunk->num_rows());
            chunk->append_column(std::move(hash_column), -1);
            ASSERT_OK(spiller->spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
            ASSERT_OK(spiller->_spilled_task_status);
            holder.push_back(chunk);
        }
        auto dummy = std::make_shared<int>();
        PredoSyncExecutor::predo = [&]() { dummy.reset(); };
        ASSERT_OK(spiller->flush<PredoSyncExecutor>(&dummy_rt_st,
                                                    spill::ResourceMemTrackerGuard(nullptr, std::weak_ptr(dummy))));
    }
}

<<<<<<< HEAD:be/test/io/spill_test.cpp
=======
// Runs a flush task the way an IO thread does when the query is cancelled while the task waits in the queue.
struct CancelBeforeRunExecutor {
    static spill::Spiller* spiller;
    static Status submit(workgroup::ScanTask task) {
        spiller->cancel();
        do {
            task.run();
        } while (!task.is_finished());
        return Status::OK();
    }
    static void force_submit(workgroup::ScanTask task) { (void)submit(std::move(task)); }
};
spill::Spiller* CancelBeforeRunExecutor::spiller = nullptr;

// https://github.com/StarRocks/starrocks/issues/84725
// The partition-wise aggregate spiller is not splittable, so a flush compacts the mem tables it chose and drops their
// hash column before the flush task writes them. A flush task that finds the spiller cancelled returns without
// writing, which leaves those mem tables full. The sink, still inside one push_chunk, keeps spilling; the next flush
// must not compact the same mem tables again, because their last column is an aggregate column by then.
TEST_F(SpillTest, partitioned_spill_after_cancelled_flush_does_not_compact_again) {
    constexpr size_t kRowsPerChunk = 1024;
    constexpr uint32_t kHotHash = 7;

    SpilledOptions options(4);
    options.mem_table_pool_size = 1;
    options.spill_mem_table_bytes_size = 16 * 1024;
    options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    options.block_manager = dummy_block_mgr.get();
    options.splittable = false;
    size_t compactions = 0;
    size_t chunks_without_hash_column = 0;
    options.skew_chunk_compactor = [&](std::vector<ChunkPtr>& chunks, const spill::SpillSkewChunkCompactContext&) {
        ++compactions;
        for (const auto& chunk : chunks) {
            chunks_without_hash_column += !chunk->is_slot_exist(Chunk::HASH_AGG_SPILL_HASH_SLOT_ID);
        }
        return Status::OK();
    };
    auto spiller = spill::make_spilled_factory()->create(options);
    spiller->set_metrics(metrics);
    ASSERT_OK(spiller->prepare(&dummy_rt_st));
    CancelBeforeRunExecutor::spiller = spiller.get();

    // Every row has the same hash, so all rows go to one partition and its mem table is skewed. The value column
    // holds that same number, so a flush that took it for the hash column would find the mem table skewed too.
    Status st;
    for (int i = 0; i < 64 && st.ok(); ++i) {
        auto chunk = std::make_shared<Chunk>();
        auto value = Int32Column::create();
        value->get_data().resize(kRowsPerChunk, kHotHash);
        chunk->append_column(std::move(value), 0);
        chunk->append_column(spill::SpillHashColumn::create(kRowsPerChunk, kHotHash),
                             Chunk::HASH_AGG_SPILL_HASH_SLOT_ID);
        st = spiller->spill<CancelBeforeRunExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{});
    }
    ASSERT_TRUE(spiller->is_cancel()) << "no flush was submitted";
    ASSERT_TRUE(st.is_cancelled()) << st;
    EXPECT_EQ(1, compactions);
    EXPECT_EQ(0, chunks_without_hash_column);
    EXPECT_EQ(0, spiller->_writer->running_flush_tasks());
}

// Submit failure on the raw-writer flush choke point must fully compensate:
// in-flight aggregate and per-writer counter back to zero, the mem-table back in
// the pool, the error published, and both observer lists woken.
TEST_F(SpillTest, submit_failure_raw_flush_compensates) {
    ObjectPool pool;
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_by_slots = order_by_slots_builder.get_res();
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();
    auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

    RandomChunkBuilder chunk_builder;
    auto factory = spill::make_spilled_factory();

    SpilledOptions spill_options;
    spill_options.mem_table_pool_size = 4;
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    spill_options.block_manager = dummy_block_mgr.get();

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    dummy_rt_st.set_enable_event_scheduler(true);
    CountingObserver sink_obs;
    CountingObserver source_obs;
    spiller->observable().subscribe_sink(&dummy_rt_st, &sink_obs);
    spiller->observable().subscribe_source(&dummy_rt_st, &source_obs);

    auto* writer = spiller->_writer->as<spill::RawSpillerWriter*>();
    const size_t pool_capacity = spill_options.mem_table_pool_size;

    // One spill acquires a mem-table from the pool into _mem_table.
    auto chunk = chunk_builder.gen(tuple, nullables);
    ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
    ASSERT_EQ(writer->_mem_table_pool.size(), pool_capacity - 1);
    ASSERT_FALSE(spiller->has_running_io_tasks());

    auto st = caller.flush<FailingSubmitExecutor>(&dummy_rt_st, EmptyMemGuard{});
    ASSERT_FALSE(st.ok());

    // Aggregate and per-writer counter fully unwound.
    ASSERT_FALSE(spiller->has_running_io_tasks());
    ASSERT_EQ(spiller->_in_flight_io.load(), 0);
    ASSERT_EQ(writer->running_flush_tasks(), 0);
    // Mem-table returned to the pool, none lost.
    ASSERT_EQ(writer->_mem_table_pool.size(), pool_capacity);
    // Error published.
    ASSERT_FALSE(spiller->task_status().ok());
    // Both lists woken (a flush completion or failure matters to the writer and the pump).
    ASSERT_GT(sink_obs.sink_count.load(), 0);
    ASSERT_GT(source_obs.source_count.load(), 0);
}

// Submit failure on the restore choke point must compensate the aggregate and
// per-reader counter, publish the error, and wake source-side sleepers only.
TEST_F(SpillTest, submit_failure_restore_compensates) {
    ObjectPool pool;
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_by_slots = order_by_slots_builder.get_res();
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();
    auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

    RandomChunkBuilder chunk_builder;
    auto factory = spill::make_spilled_factory();

    SpilledOptions spill_options;
    spill_options.mem_table_pool_size = 4;
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    spill_options.block_manager = dummy_block_mgr.get();

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    // Spill + flush some data so there is a non-empty stream to restore from.
    size_t test_loop = 256;
    for (size_t i = 0; i < test_loop; ++i) {
        auto chunk = chunk_builder.gen(tuple, nullables);
        ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
        ASSERT_OK(spiller->_spilled_task_status);
    }
    ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));

    dummy_rt_st.set_enable_event_scheduler(true);
    CountingObserver sink_obs;
    CountingObserver source_obs;
    spiller->observable().subscribe_sink(&dummy_rt_st, &sink_obs);
    spiller->observable().subscribe_source(&dummy_rt_st, &source_obs);

    // trigger_restore acquires the input stream on first call, then submits a
    // restore task; FailingSubmitExecutor makes that submit fail.
    auto st = caller.trigger_restore<FailingSubmitExecutor>(&dummy_rt_st, EmptyMemGuard{});
    ASSERT_FALSE(st.ok());

    ASSERT_FALSE(spiller->has_running_io_tasks());
    ASSERT_EQ(spiller->_in_flight_io.load(), 0);
    ASSERT_EQ(spiller->_reader->running_restore_tasks(), 0);
    ASSERT_FALSE(spiller->task_status().ok());
    // Restore feeds only readers: source woken, sink untouched.
    ASSERT_GT(source_obs.source_count.load(), 0);
    ASSERT_EQ(sink_obs.sink_count.load(), 0);
}

// Submit failure on the partitioned-writer flush choke point must compensate the
// aggregate and per-writer counter, publish the error, and wake both lists.
TEST_F(SpillTest, submit_failure_partitioned_flush_compensates) {
    ObjectPool pool;
    std::vector<bool> nullables = {false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT;
    auto tuple_slots = tuple_slots_builder.get_res();

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, {}, tuple_slots);
    ASSERT_OK(ctx_st.status());

    std::vector<ExprContext*> tuple;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, tuple_slots, &tuple, &dummy_rt_st));

    RandomChunkBuilder chunk_builder;
    auto factory = spill::make_spilled_factory();

    SpilledOptions spill_options(4);
    spill_options.mem_table_pool_size = 1;
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    spill_options.block_manager = dummy_block_mgr.get();

    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::PartitionedSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    dummy_rt_st.set_enable_event_scheduler(true);
    CountingObserver sink_obs;
    CountingObserver source_obs;
    spiller->observable().subscribe_sink(&dummy_rt_st, &sink_obs);
    spiller->observable().subscribe_source(&dummy_rt_st, &source_obs);

    size_t test_loop = 1024;
    for (size_t i = 0; i < test_loop; ++i) {
        auto chunk = chunk_builder.gen(tuple, nullables);
        auto hash_column = spill::SpillHashColumn::create(chunk->num_rows());
        chunk->append_column(std::move(hash_column), -1);
        ASSERT_OK(spiller->spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
        ASSERT_OK(spiller->_spilled_task_status);
    }

    auto st = spiller->flush<FailingSubmitExecutor>(&dummy_rt_st, EmptyMemGuard{});
    ASSERT_FALSE(st.ok());

    ASSERT_FALSE(spiller->has_running_io_tasks());
    ASSERT_EQ(spiller->_in_flight_io.load(), 0);
    ASSERT_EQ(spiller->_writer->running_flush_tasks(), 0);
    ASSERT_FALSE(spiller->task_status().ok());
    ASSERT_GT(sink_obs.sink_count.load(), 0);
    ASSERT_GT(source_obs.source_count.load(), 0);
}

// Helper: build a prepared raw spiller with a subscribed observer pair.
struct RawSpillerFixture {
    RawSpillerFixture(SpillTest* test, ObjectPool* pool, RuntimeState* state, size_t pool_size)
            : _test(test), _state(state) {
        TExprBuilder order_by_slots_builder;
        order_by_slots_builder << TYPE_INT;
        order_by_slots = order_by_slots_builder.get_res();
        TExprBuilder tuple_slots_builder;
        tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
        tuple_slots = tuple_slots_builder.get_res();

        auto ctx_st = no_partition_context(pool, state, order_by_slots, tuple_slots);
        CHECK(ctx_st.ok());
        ctx = ctx_st.value();

        auto factory = spill::make_spilled_factory();
        SpilledOptions spill_options;
        spill_options.mem_table_pool_size = pool_size;
        spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
        spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
        spill_options.block_manager = test->dummy_block_mgr.get();
        spiller = factory->create(spill_options);
        spiller->set_metrics(test->metrics);
        CHECK(spiller->prepare(state).ok());

        state->set_enable_event_scheduler(true);
        spiller->observable().subscribe_sink(state, &sink_obs);
        spiller->observable().subscribe_source(state, &source_obs);
    }

    std::vector<TExpr> order_by_slots;
    std::vector<TExpr> tuple_slots;
    SpillTestContext* ctx = nullptr;
    std::shared_ptr<spill::Spiller> spiller;
    CountingObserver sink_obs;
    CountingObserver source_obs;
    SpillTest* _test;
    RuntimeState* _state;
};

// A raw-writer flush completion wakes both the sink and the source list, even with pool_size > 1 (the
// first mem-table return must wake).
TEST_F(SpillTest, emission_e1_raw_flush_wakes_both_lists) {
    ObjectPool pool;
    RawSpillerFixture fx(this, &pool, &dummy_rt_st, /*pool_size=*/3);
    RandomChunkBuilder chunk_builder;
    auto& tuple = fx.ctx->sort_exprs.sort_tuple_slot_expr_ctxs();
    std::vector<bool> nullables = {false, false};
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(fx.spiller.get());

    auto chunk = chunk_builder.gen(tuple, nullables);
    ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));

    ASSERT_EQ(fx.sink_obs.sink_count.load(), 0);
    ASSERT_EQ(fx.source_obs.source_count.load(), 0);

    ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));

    // First return wakes: both lists notified, in-flight back to zero.
    ASSERT_GT(fx.sink_obs.sink_count.load(), 0);
    ASSERT_GT(fx.source_obs.source_count.load(), 0);
    ASSERT_FALSE(fx.spiller->has_running_io_tasks());
}

// The synchronous flush-all path. set_flush_all_call_back registered with
// zero running flush tasks runs the callback on the calling thread and fires the
// source wakeup (read phase may begin), with no IO thread involved.
TEST_F(SpillTest, emission_e3_sync_flush_all_wakes_source) {
    ObjectPool pool;
    RawSpillerFixture fx(this, &pool, &dummy_rt_st, /*pool_size=*/4);
    RandomChunkBuilder chunk_builder;
    auto& tuple = fx.ctx->sort_exprs.sort_tuple_slot_expr_ctxs();
    std::vector<bool> nullables = {false, false};
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(fx.spiller.get());

    // Spill + flush some data so the stream is non-empty and spilled() is true.
    for (size_t i = 0; i < 64; ++i) {
        auto chunk = chunk_builder.gen(tuple, nullables);
        ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
    }
    ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));
    ASSERT_FALSE(fx.spiller->has_running_io_tasks());

    int32_t source_before = fx.source_obs.source_count.load();
    bool cb_ran = false;
    // No flush task is in flight, so the wrapper runs synchronously here.
    ASSERT_OK(fx.spiller->set_flush_all_call_back<SyncExecutor>(
            [&]() {
                cb_ran = true;
                return Status::OK();
            },
            &dummy_rt_st, EmptyMemGuard{}));
    ASSERT_TRUE(cb_ran);
    ASSERT_GT(fx.source_obs.source_count.load(), source_before);
}

// A restore completion wakes the source list only.
TEST_F(SpillTest, emission_e4_restore_wakes_source) {
    ObjectPool pool;
    RawSpillerFixture fx(this, &pool, &dummy_rt_st, /*pool_size=*/4);
    RandomChunkBuilder chunk_builder;
    auto& tuple = fx.ctx->sort_exprs.sort_tuple_slot_expr_ctxs();
    std::vector<bool> nullables = {false, false};
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(fx.spiller.get());

    for (size_t i = 0; i < 256; ++i) {
        auto chunk = chunk_builder.gen(tuple, nullables);
        ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
    }
    ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));

    int32_t sink_before = fx.sink_obs.sink_count.load();
    int32_t source_before = fx.source_obs.source_count.load();

    ASSERT_OK(caller.trigger_restore<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));

    // Restore completion woke the source list; the sink list is untouched.
    ASSERT_GT(fx.source_obs.source_count.load(), source_before);
    ASSERT_EQ(fx.sink_obs.sink_count.load(), sink_before);
    ASSERT_FALSE(fx.spiller->has_running_io_tasks());
}

// reset_state must refuse while IO is in flight: swapping
// writer/reader out from under a task that captured the raw pointers is unsafe.
// Drive the in-flight aggregate through the public accessors so the guard is
// tested deterministically, without thread/timing dependence.
TEST_F(SpillTest, reset_state_refuses_while_io_in_flight) {
    ObjectPool pool;
    RawSpillerFixture fx(this, &pool, &dummy_rt_st, /*pool_size=*/4);

    ASSERT_FALSE(fx.spiller->has_running_io_tasks());
    ASSERT_OK(fx.spiller->reset_state(&dummy_rt_st));

    fx.spiller->increase_in_flight_io();
    ASSERT_TRUE(fx.spiller->has_running_io_tasks());
    ASSERT_FALSE(fx.spiller->reset_state(&dummy_rt_st).ok());

    fx.spiller->decrease_in_flight_io();
    ASSERT_FALSE(fx.spiller->has_running_io_tasks());
    ASSERT_OK(fx.spiller->reset_state(&dummy_rt_st));
}

// Observer lists live on the Spiller and must survive reset_state: re-prepare
// reallocates writer/reader but must not clear or re-append observers
// (subscribe-once-per-driver-lifetime).
TEST_F(SpillTest, observers_survive_reset_state) {
    ObjectPool pool;
    RawSpillerFixture fx(this, &pool, &dummy_rt_st, /*pool_size=*/4);

    ASSERT_EQ(fx.spiller->observable().observer_count(), 2);
    ASSERT_OK(fx.spiller->reset_state(&dummy_rt_st));
    ASSERT_EQ(fx.spiller->observable().observer_count(), 2);

    // Still wired after reset: a notify reaches the same observers.
    int32_t source_before = fx.source_obs.source_count.load();
    fx.spiller->notify_source_observers();
    ASSERT_GT(fx.source_obs.source_count.load(), source_before);
}

// detach during an in-flight notify on the spiller's own observable must not
// crash (locked iteration vs exclusive clear, TSAN; jthread pattern).
TEST_F(SpillTest, detach_notify_race_on_spiller) {
    ObjectPool pool;
    RawSpillerFixture fx(this, &pool, &dummy_rt_st, /*pool_size=*/4);

    std::vector<std::jthread> threads;
    threads.emplace_back([&]() { fx.spiller->notify_source_observers(); });
    threads.emplace_back([&]() { fx.spiller->notify_sink_observers(); });
    threads.emplace_back([&]() { fx.spiller->observable().detach_observers(); });
    for (auto& thread : threads) {
        thread.join();
    }
    ASSERT_EQ(fx.spiller->observable().observer_count(), 0);
}

TEST_F(SpillTest, resource_mem_tracker_guard_should_protect_query_lifetime) {
    auto lifetime = std::make_shared<QueryContextLifetime>();
    auto guard = spill::ResourceMemTrackerGuard(nullptr, std::weak_ptr<QueryContextLifetime>(lifetime));

    ASSERT_TRUE(guard.scoped_begin());
    guard.scoped_end();

    lifetime.reset();
    ASSERT_FALSE(guard.scoped_begin());
}

TEST_F(SpillTest, resource_mem_tracker_guard_should_require_all_resources) {
    auto lifetime = std::make_shared<QueryContextLifetime>();
    auto first_resource = std::make_shared<int>();
    auto second_resource = std::make_shared<int>();

    auto guard =
            spill::ResourceMemTrackerGuard(nullptr, std::weak_ptr<QueryContextLifetime>(lifetime),
                                           std::weak_ptr<int>(first_resource), std::weak_ptr<int>(second_resource));
    ASSERT_TRUE(guard.scoped_begin());
    guard.scoped_end();

    second_resource.reset();
    ASSERT_FALSE(guard.scoped_begin());
}

>>>>>>> 55c0002 ([BugFix] Stop compacting spilled mem tables again after the spiller is cancelled (#84835)):be/test/compute_env/spill/spill_test.cpp
TEST_F(SpillTest, aligned_buffer) {
    spill::AlignedBuffer buffer;
    ASSERT_EQ(buffer.data(), nullptr);
    auto is_aligned = [](void* ptr, std::size_t alignment) {
        return reinterpret_cast<uintptr_t>(ptr) % alignment == 0;
    };
    buffer.resize(1);
    buffer.data()[0] = '@';
    ASSERT_TRUE(is_aligned(buffer.data(), 4096));
    buffer.resize(8192);
    ASSERT_EQ(buffer.data()[0], '@');
    ASSERT_TRUE(is_aligned(buffer.data(), 4096));
    buffer.resize(1);
    ASSERT_EQ(buffer.data()[0], '@');
    ASSERT_TRUE(is_aligned(buffer.data(), 4096));
}

// Rejects exactly the O_DIRECT opens and forwards everything else, so the container's
// direct-IO-unsupported fallback can be driven on any platform. tmpfs used to serve this purpose
// (it had no direct_IO), but modern kernels accept O_DIRECT on it, so the refusal has to be
// injected rather than found.
class RefuseDirectWriteFileSystem : public FileSystem {
public:
    explicit RefuseDirectWriteFileSystem(std::shared_ptr<FileSystem> delegate) : _fs(std::move(delegate)) {}

    size_t direct_open_attempts() const { return _direct_open_attempts; }

    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const WritableFileOptions& opts,
                                                              const std::string& fname) override {
        if (opts.direct_write) {
            ++_direct_open_attempts;
            return Status::InvalidArgument("injected: filesystem does not support direct IO");
        }
        return _fs->new_writable_file(opts, fname);
    }

    Type type() const override { return _fs->type(); }
    StatusOr<std::unique_ptr<SequentialFile>> new_sequential_file(const SequentialFileOptions& opts,
                                                                  const std::string& fname) override {
        return _fs->new_sequential_file(opts, fname);
    }
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& fname) override {
        return _fs->new_random_access_file(opts, fname);
    }
    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const std::string& fname) override {
        return _fs->new_writable_file(fname);
    }
    Status path_exists(const std::string& fname) override { return _fs->path_exists(fname); }
    Status get_children(const std::string& dir, std::vector<std::string>* result) override {
        return _fs->get_children(dir, result);
    }
    Status iterate_dir(const std::string& dir, const std::function<bool(std::string_view)>& cb) override {
        return _fs->iterate_dir(dir, cb);
    }
    Status iterate_dir2(const std::string& dir, const std::function<bool(DirEntry)>& cb) override {
        return _fs->iterate_dir2(dir, cb);
    }
    Status delete_file(const std::string& fname) override { return _fs->delete_file(fname); }
    Status create_dir(const std::string& dirname) override { return _fs->create_dir(dirname); }
    Status create_dir_if_missing(const std::string& dirname, bool* created) override {
        return _fs->create_dir_if_missing(dirname, created);
    }
    Status create_dir_recursive(const std::string& dirname) override { return _fs->create_dir_recursive(dirname); }
    Status delete_dir(const std::string& dirname) override { return _fs->delete_dir(dirname); }
    Status delete_dir_recursive(const std::string& dirname) override { return _fs->delete_dir_recursive(dirname); }
    Status sync_dir(const std::string& dirname) override { return _fs->sync_dir(dirname); }
    StatusOr<bool> is_directory(const std::string& path) override { return _fs->is_directory(path); }
    Status canonicalize(const std::string& path, std::string* result) override {
        return _fs->canonicalize(path, result);
    }
    StatusOr<uint64_t> get_file_size(const std::string& fname) override { return _fs->get_file_size(fname); }
    StatusOr<uint64_t> get_file_modified_time(const std::string& fname) override {
        return _fs->get_file_modified_time(fname);
    }
    Status rename_file(const std::string& src, const std::string& target) override {
        return _fs->rename_file(src, target);
    }
    Status link_file(const std::string& old_path, const std::string& new_path) override {
        return _fs->link_file(old_path, new_path);
    }

private:
    std::shared_ptr<FileSystem> _fs;
    size_t _direct_open_attempts = 0;
};

// Records every AcquireBlockOptions the spill path asks for, then delegates so the write still
// happens end to end (including the container's real open, so an O_DIRECT-hostile filesystem
// exercises the buffered fallback rather than failing the test).
class OptionsRecordingBlockManager : public spill::BlockManager {
public:
    explicit OptionsRecordingBlockManager(spill::BlockManager* delegate) : _delegate(delegate) {}
    Status open() override { return _delegate->open(); }
    void close() override { _delegate->close(); }
    StatusOr<spill::BlockPtr> acquire_block(const spill::AcquireBlockOptions& opts) override {
        _seen.push_back(opts);
        return _delegate->acquire_block(opts);
    }
    Status release_block(spill::BlockPtr block) override { return _delegate->release_block(std::move(block)); }

    const std::vector<spill::AcquireBlockOptions>& seen() const { return _seen; }

private:
    spill::BlockManager* _delegate;
    std::vector<spill::AcquireBlockOptions> _seen;
};

// spill_enable_direct_io used to stop at the output stream: AcquireBlockOptions.direct_io was
// never assigned, so the container opened the file buffered no matter what the session asked
// for. Assert the session value actually reaches the block manager, for both settings, with a
// full spill behind each so the container's open and write paths run for real.
TEST_F(SpillTest, direct_io_option_reaches_block_manager) {
    for (bool direct_io : {false, true}) {
        ObjectPool pool;
        TExprBuilder order_by_slots_builder;
        order_by_slots_builder << TYPE_INT;
        auto order_by_slots = order_by_slots_builder.get_res();
        std::vector<bool> nullables = {false, false};
        TExprBuilder tuple_slots_builder;
        tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
        auto tuple_slots = tuple_slots_builder.get_res();

        dummy_rt_st._query_options.spill_enable_direct_io = direct_io;

        auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
        ASSERT_OK(ctx_st.status());
        auto ctx = ctx_st.value();
        auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

        // A private block manager per iteration, NOT the fixture's. LogBlockManager caches
        // containers keyed by (affinity group, dir, plan node id) and direct_io is not part of
        // that key, so a shared manager would hand the second iteration the first one's already
        // open buffered container and never take the O_DIRECT open path at all.
        TUniqueId query_id = generate_uuid();
        std::string dir_path = config::storage_root_path + "/spill_test_data/" + print_id(query_id);
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir_path));
        spill::DirManager dir_mgr;
        ASSERT_OK(dir_mgr.init(dir_path));
        spill::LogBlockManager block_mgr(query_id, &dir_mgr);

        OptionsRecordingBlockManager recorder(&block_mgr);
        SpilledOptions spill_options;
        spill_options.mem_table_pool_size = 4;
        spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
        spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
        spill_options.block_manager = &recorder;

        RandomChunkBuilder chunk_builder;
        auto factory = spill::make_spilled_factory();
        auto spiller = factory->create(spill_options);
        spiller->set_metrics(metrics);
        SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
        ASSERT_OK(spiller->prepare(&dummy_rt_st));

        for (size_t i = 0; i < 128; ++i) {
            auto chunk = chunk_builder.gen(tuple, nullables);
            ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
            ASSERT_OK(spiller->_spilled_task_status);
        }
        ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));

        ASSERT_FALSE(recorder.seen().empty()) << "no block acquired, direct_io=" << direct_io;
        for (const auto& opts : recorder.seen()) {
            EXPECT_EQ(direct_io, opts.direct_io) << "direct_io not propagated, expected " << direct_io;
        }
    }
    dummy_rt_st._query_options.spill_enable_direct_io = false;
}

// Not every filesystem implements direct IO, and because spill_enable_direct_io was a silent no-op
// until now, a deployment may already run with it on such a filesystem and depend on spilling
// working. So a failing O_DIRECT open must degrade to a buffered one rather than fail the query.
TEST_F(SpillTest, direct_io_open_failure_falls_back_to_buffered) {
    ObjectPool pool;
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_by_slots = order_by_slots_builder.get_res();
    std::vector<bool> nullables = {false, false};
    TExprBuilder tuple_slots_builder;
    tuple_slots_builder << TYPE_INT << TYPE_SMALLINT;
    auto tuple_slots = tuple_slots_builder.get_res();

    dummy_rt_st._query_options.spill_enable_direct_io = true;

    auto ctx_st = no_partition_context(&pool, &dummy_rt_st, order_by_slots, tuple_slots);
    ASSERT_OK(ctx_st.status());
    auto ctx = ctx_st.value();
    auto& tuple = ctx->sort_exprs.sort_tuple_slot_expr_ctxs();

    TUniqueId query_id = generate_uuid();
    std::string dir_path = config::storage_root_path + "/spill_test_data/" + print_id(query_id);
    ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir_path));
    std::shared_ptr<FileSystem> posix(FileSystem::Default(), [](FileSystem*) {});
    auto refusing_fs = std::make_shared<RefuseDirectWriteFileSystem>(std::move(posix));
    auto dir = std::make_shared<spill::Dir>(dir_path, refusing_fs, std::numeric_limits<int64_t>::max());
    spill::DirManager dir_mgr(std::vector<spill::DirPtr>{dir});
    spill::LogBlockManager block_mgr(query_id, &dir_mgr);

    SpilledOptions spill_options;
    spill_options.mem_table_pool_size = 4;
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    spill_options.block_manager = &block_mgr;

    RandomChunkBuilder chunk_builder;
    auto factory = spill::make_spilled_factory();
    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    SpillerCaller<spill::RawSpillerWriter*, spill::SpillerReader*> caller(spiller.get());
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    size_t input_rows = 0;
    for (size_t i = 0; i < 128; ++i) {
        auto chunk = chunk_builder.gen(tuple, nullables);
        input_rows += chunk->num_rows();
        ASSERT_OK(caller.spill<SyncExecutor>(&dummy_rt_st, chunk, EmptyMemGuard{}));
        ASSERT_OK(spiller->_spilled_task_status);
    }
    ASSERT_OK(caller.flush<SyncExecutor>(&dummy_rt_st, EmptyMemGuard{}));

    // The point of the test: the O_DIRECT open was attempted and refused, and every spill above
    // still succeeded on the buffered retry. Without the fallback the first open failure
    // propagates out of LogBlockContainer::open() and each of those ASSERT_OKs fails instead.
    EXPECT_GT(refusing_fs->direct_open_attempts(), 0u) << "no O_DIRECT open was attempted";
    EXPECT_GT(input_rows, 0u);

    dummy_rt_st._query_options.spill_enable_direct_io = false;
}

// Child of a BufferedInputStream whose first get_next blocks until the test opens the gate, so the test
// can hold the buffered stream's prefetch flag while another restore task asks for a prefetch.
class GatedInputStream final : public spill::SpillInputStream {
public:
    explicit GatedInputStream(int num_chunks) : _remaining(num_chunks) {}

    StatusOr<ChunkUniquePtr> get_next(workgroup::YieldContext& yield_ctx, spill::SerdeContext& ctx) override {
        if (_calls.fetch_add(1) == 0) {
            _entered.set_value();
            _gate.wait();
        }
        if (_remaining-- <= 0) {
            return Status::EndOfFile("end of gated stream");
        }
        return std::make_unique<Chunk>();
    }
    bool is_ready() override { return true; }
    void close() override {}

    void wait_entered() { _entered_future.wait(); }
    void open_gate() { _gate_promise.set_value(); }
    int calls() const { return _calls.load(); }

private:
    int _remaining;
    std::atomic_int _calls{0};
    std::promise<void> _entered;
    std::future<void> _entered_future = _entered.get_future();
    std::promise<void> _gate_promise;
    std::shared_future<void> _gate = _gate_promise.get_future().share();
};

// Regression test for a lost wakeup in BufferedInputStream::prefetch. Restore tasks that found the
// prefetch flag held used to return without doing anything; when they all landed while the holder was
// on its way out after reading its single chunk, nothing read the next chunk and the spilled sort source
// waited forever (row_number() over a force-spilled sort hung until query timeout). A prefetch request
// that loses the race must be served by the task holding the flag.
TEST_F(SpillTest, buffered_input_stream_serves_prefetch_request_that_lost_the_race) {
    SpilledOptions spill_options;
    spill_options.mem_table_pool_size = 1;
    spill_options.spill_mem_table_bytes_size = 1 * 1024 * 1024;
    spill_options.spill_type = spill::SpillFormaterType::SPILL_BY_COLUMN;
    spill_options.block_manager = dummy_block_mgr.get();
    auto factory = spill::make_spilled_factory();
    auto spiller = factory->create(spill_options);
    spiller->set_metrics(metrics);
    ASSERT_OK(spiller->prepare(&dummy_rt_st));

    auto child = std::make_shared<GatedInputStream>(/*num_chunks=*/4);
    auto stream = spill::detail::make_buffered_input_stream(/*capacity=*/4, child, spiller.get());

    auto holder = std::async(std::launch::async, [&stream]() {
        workgroup::YieldContext yield_ctx;
        spill::SerdeContext ctx;
        return stream->prefetch(yield_ctx, ctx);
    });
    // The holder owns the prefetch flag and is blocked reading its chunk.
    child->wait_entered();

    workgroup::YieldContext yield_ctx;
    spill::SerdeContext ctx;
    // This request loses the race for the flag and returns immediately without reading.
    ASSERT_OK(stream->prefetch(yield_ctx, ctx));
    ASSERT_EQ(child->calls(), 1);

    child->open_gate();
    ASSERT_OK(holder.get());

    // The holder served the request that lost the race: two chunks were read, not one.
    EXPECT_EQ(child->calls(), 2);
    ASSERT_TRUE(stream->is_ready());
    ASSERT_OK(stream->get_next(yield_ctx, ctx).status());
    ASSERT_TRUE(stream->is_ready());
    ASSERT_OK(stream->get_next(yield_ctx, ctx).status());
    ASSERT_FALSE(stream->is_ready());
    ASSERT_FALSE(stream->eof());
}

/*
TEST_F(SpillTest, file_group_test) {
    auto chunk = std::make_unique<Chunk>();
    chunk->append_column(Int32Column::create(), 0);
    chunk->append_column(Int64Column::create(), 1);
    auto formater_st =
            SpillFormater::create(SpillFormaterType::SPILL_BY_COLUMN, [&]() { return chunk->clone_unique(); });
    ASSERT_OK(formater_st.status());
    SpilledFileGroup file_group(*formater_st.value());

    auto fs = FileSystem::Default();
    std::string path = "/";
    std::vector<std::string> result;
    ASSERT_OK(fs->get_children(path, &result));

    for (const auto& st : result) {
        auto spill_file = std::make_shared<SpillFile>(path + "/" + st, FileSystem::Default());
        file_group.append_file(spill_file);
    }

    auto factory = make_spilled_factory();

    ObjectPool pool;
    SortExecExprs sort_exprs;
    TExprBuilder order_by_slots_builder;
    order_by_slots_builder << TYPE_INT;
    auto order_bys = order_by_slots_builder.get_res();

    ASSERT_OK(sort_exprs.init(order_bys, nullptr, &pool, &dummy_rt_st));
    ASSERT_OK(sort_exprs.prepare(&dummy_rt_st, {}, {}));
    ASSERT_OK(sort_exprs.open(&dummy_rt_st));

    SortDescs descs = SortDescs::asc_null_first(1);
    auto vst = file_group.as_sorted_stream(factory, &dummy_rt_st, &sort_exprs, &descs);
    ASSERT_OK(vst.status());

    auto [stream, tasks] = std::move(vst.value());
    stream->is_ready();

    SpillFormatContext context;

    int32_t last_value = -1;
    Status st;
    while (!stream->eof()) {
        for (auto& task : tasks) {
            auto st = task->do_read(context);
            if (!st.is_end_of_file()) {
                ASSERT_OK(st);
            }
        }
        stream->is_ready();
        auto res = stream->read(context);
        ASSERT_OK(res.status());
        auto chunk = std::move(res.value());
        auto icol = down_cast<Int32Column*>(chunk->columns()[0].get());
        auto data = icol->get_data();
        DCHECK(std::is_sorted(data.begin(), data.end()));
        DCHECK_GE(data[0], last_value);
        last_value = data[data.size() - 1];
    }
}
*/

} // namespace starrocks::vectorized
