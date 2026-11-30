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
#include <mutex>
#include <utility>

#include "column/chunk.h"
#include "column/vectorized_fwd.h"
#include "common/logging.h"
#include "common/status.h"
#include "exec/spill/common.h"
#include "exec/spill/executor.h"
#include "exec/spill/input_stream.h"
#include "exec/spill/serde.h"
#include "exec/spill/spill_components.h"
#include "exec/spill/spiller.h"
#include "exec/workgroup/work_group_fwd.h"
#include "gen_cpp/InternalService_types.h"
#include "storage/chunk_helper.h"
#include "util/defer_op.h"
#include "util/failpoint/fail_point.h"
#include "util/runtime_profile.h"

namespace starrocks::spill {
DECLARE_FAIL_POINT(spill_restore_sleep);
DECLARE_FAIL_POINT(spill_restore_error);

template <class TaskExecutor, class MemGuard>
Status Spiller::spill(RuntimeState* state, const ChunkPtr& chunk, MemGuard&& guard) {
    SCOPED_TIMER(_metrics.append_data_timer);
    RETURN_IF_ERROR(task_status());
    DCHECK(!chunk->is_empty());
    DCHECK(!is_full());

    COUNTER_UPDATE(_metrics.spill_rows, chunk->num_rows());
    _spilled_append_rows += chunk->num_rows();
    TRACE_SPILL_LOG << "spilled rows:" << chunk->num_rows() << ",cumulative:" << _spilled_append_rows
                    << ",spiller:" << this;

    if (_chunk_builder.chunk_schema()->empty()) {
        if (!_opts.splittable && _opts.init_partition_nums > 0) {
            // For splittable spiller, we need to set the schema before spilling.
            // This is because the partitioned spiller needs to know the schema of the chunk.
            ChunkPtr new_chunk = chunk->clone_empty(0);
            new_chunk->remove_column_by_slot_id(Chunk::HASH_AGG_SPILL_HASH_SLOT_ID);
            _chunk_builder.chunk_schema()->set_schema(new_chunk);
        } else {
            // For non-splittable spiller, we can set the schema after spilling.
            // This is because the raw spiller does not need to know the schema of the chunk.
            _chunk_builder.chunk_schema()->set_schema(chunk);
        }

        RETURN_IF_ERROR(_serde->prepare());
        _init_max_block_nums();
    }

    if (_opts.init_partition_nums > 0) {
        return _writer->as<PartitionedSpillerWriter*>()->spill<TaskExecutor>(state, chunk, guard);
    } else {
        return _writer->as<RawSpillerWriter*>()->spill<TaskExecutor>(state, chunk, guard);
    }
}

template <class TaskExecutor, class Processer, class MemGuard>
Status Spiller::partitioned_spill(RuntimeState* state, const ChunkPtr& chunk, SpillHashColumn* hash_column,
                                  Processer&& processer, MemGuard&& guard) {
    SCOPED_TIMER(_metrics.append_data_timer);
    RETURN_IF_ERROR(task_status());
    DCHECK(!chunk->is_empty());
    COUNTER_UPDATE(_metrics.spill_rows, chunk->num_rows());
    DCHECK_GT(_opts.init_partition_nums, 0);

    if (_chunk_builder.chunk_schema()->empty()) {
        _chunk_builder.chunk_schema()->set_schema(chunk);
        RETURN_IF_ERROR(_serde->prepare());
        _init_max_block_nums();
    }

    std::vector<uint32_t> indexs;
    auto writer = _writer->as<PartitionedSpillerWriter*>();
    {
        SCOPED_TIMER(_metrics.shuffle_timer);
        writer->shuffle(indexs, hash_column);
        writer->process_partition_data(chunk, indexs, std::forward<Processer>(processer));
    }
    COUNTER_SET(_metrics.partition_writer_peak_memory_usage, writer->mem_consumption());
    RETURN_IF_ERROR(writer->flush_if_full<TaskExecutor>(state, guard));
    return Status::OK();
}

template <class TaskExecutor, class MemGuard>
Status Spiller::flush(RuntimeState* state, MemGuard&& guard) {
    RETURN_IF_ERROR(task_status());
    if (_opts.init_partition_nums > 0) {
        return _writer->as<PartitionedSpillerWriter*>()->flush<TaskExecutor>(state, true, guard);
    } else {
        return _writer->as<RawSpillerWriter*>()->flush<TaskExecutor>(state, guard);
    }
}

template <class TaskExecutor, class MemGuard>
StatusOr<ChunkPtr> Spiller::restore(RuntimeState* state, MemGuard&& guard) {
    RETURN_IF_ERROR(task_status());
    if (is_cancel()) {
        return Status::Cancelled("cancelled by pipeline");
    }

    ASSIGN_OR_RETURN(auto chunk, _reader->restore<TaskExecutor>(state, guard));
    chunk->check_or_die();
    _restore_read_rows += chunk->num_rows();

    RETURN_IF_ERROR(trigger_restore<TaskExecutor>(state, std::forward<MemGuard>(guard)));
    return chunk;
}

template <class TaskExecutor, class MemGuard>
Status Spiller::trigger_restore(RuntimeState* state, MemGuard&& guard) {
    return _reader->trigger_restore<TaskExecutor>(state, guard);
}

template <class TaskExecutor, class MemGuard>
Status RawSpillerWriter::spill(RuntimeState* state, const ChunkPtr& chunk, MemGuard&& guard) {
    if (_mem_table == nullptr) {
        _mem_table = _acquire_mem_table_from_pool();
        DCHECK(_mem_table != nullptr);
    }

    RETURN_IF_ERROR(_mem_table->append(chunk));

    if (_mem_table->is_full()) {
        return flush<TaskExecutor>(state, std::forward<MemGuard>(guard));
    }

    return Status::OK();
}

template <class TaskExecutor, class MemGuard>
Status RawSpillerWriter::flush(RuntimeState* state, MemGuard&& guard) {
    MemTablePtr captured_mem_table;
    {
        std::lock_guard l(_mutex);
        captured_mem_table = std::move(_mem_table);
    }
    auto defer = DeferOp([&]() {
        if (captured_mem_table) {
            std::lock_guard _(_mutex);
            _mem_table_pool.emplace(std::move(captured_mem_table));
        }
    });

    if (captured_mem_table == nullptr) {
        return Status::OK();
    }
    RETURN_IF_ERROR(captured_mem_table->done());

    _running_flush_tasks++;
    auto task = [this, state, guard = guard, mem_table = std::move(captured_mem_table),
                 trace = TraceInfo(state)](auto& yield_ctx) {
        SCOPED_SET_TRACE_INFO({}, trace.query_id, trace.fragment_id);
        auto yield_defer = yield_ctx.defer_finished();
        RETURN_IF(!guard.scoped_begin(), Status::Cancelled("cancelled"));
        DEFER_GUARD_END(guard);
        SCOPED_TIMER(_spiller->metrics().flush_timer);
        DCHECK_GT(_running_flush_tasks, 0);
        DCHECK(has_pending_data());
        //
        if (!yield_ctx.task_context_data.has_value()) {
            yield_ctx.task_context_data =
                    SpillIOTaskContextPtr(std::make_shared<FlushContext>(_spiller->shared_from_this()));
        }
        auto defer = CancelableDefer([&]() {
            {
                std::lock_guard _(_mutex);
                _mem_table_pool.emplace(std::move(mem_table));
            }
            _spiller->update_spilled_task_status(_decrease_running_flush_tasks());
        });

        if (_spiller->is_cancel() || !_spiller->task_status().ok()) {
<<<<<<< HEAD:be/src/exec/spill/spiller.hpp
            return Status::OK();
=======
            // The mem table is not written; see the partitioned flush task below.
            _spiller->update_spilled_task_status(Status::Cancelled("cancelled by pipeline"));
            return CompletionDecided(guarded);
>>>>>>> 55c0002 ([BugFix] Stop compacting spilled mem tables again after the spiller is cancelled (#84835)):be/src/compute_env/spill/spiller.hpp
        }

        yield_ctx.time_spent_ns = 0;
        yield_ctx.need_yield = false;

        _spiller->update_spilled_task_status(yieldable_flush_task(yield_ctx, state, mem_table));
        if (yield_ctx.need_yield && !yield_ctx.is_finished()) {
            COUNTER_UPDATE(_spiller->metrics().flush_task_yield_times, 1);
            defer.cancel();
            yield_defer.cancel();
        }

        return Status::OK();
    };

    auto yield_func = [&](workgroup::ScanTask&& task) { TaskExecutor::force_submit(std::move(task)); };
    auto query_type = state->query_options().query_type;
    auto io_task = workgroup::ScanTask(_spiller->options().wg, std::move(task), std::move(yield_func));
    io_task.set_query_type(query_type);
    RETURN_IF_ERROR(TaskExecutor::submit(std::move(io_task)));
    COUNTER_UPDATE(_spiller->metrics().flush_io_task_count, 1);
    COUNTER_SET(_spiller->metrics().peak_flush_io_task_count, _running_flush_tasks.load());
    return Status::OK();
}

template <class TaskExecutor, class MemGuard>
StatusOr<ChunkPtr> SpillerReader::restore(RuntimeState* state, MemGuard&& guard) {
    SCOPED_TIMER(_spiller->metrics().restore_from_buffer_timer);
    workgroup::YieldContext mock_ctx;
    ASSIGN_OR_RETURN(auto chunk, _stream->get_next(mock_ctx, _spill_read_ctx));
    RETURN_IF_ERROR(trigger_restore<TaskExecutor>(state, std::forward<MemGuard>(guard)));
    _read_rows += chunk->num_rows();
    COUNTER_UPDATE(_spiller->metrics().restore_rows, chunk->num_rows());
    TRACE_SPILL_LOG << "restore rows: " << chunk->num_rows() << ", total restored: " << _read_rows << ", " << this;
    return chunk;
}

template <class TaskExecutor, class MemGuard>
Status SpillerReader::trigger_restore(RuntimeState* state, MemGuard&& guard) {
    if (_stream == nullptr) {
        return Status::OK();
    }
    // if all is well and input stream enable prefetch and not eof
    if (!_stream->eof()) {
        // make sure _running_restore_tasks < io_tasks_per_scan_operator to avoid scan overloaded
        if (_stream->is_ready() && _running_restore_tasks >= config::io_tasks_per_scan_operator) {
            return Status::OK();
        }
        _running_restore_tasks++;
        auto restore_task = [this, guard, trace = TraceInfo(state), _stream = _stream](auto& yield_ctx) {
            SCOPED_SET_TRACE_INFO({}, trace.query_id, trace.fragment_id);
            SCOPED_SET_MODULE_TYPE(ThreadModuleType::QUERY);
            auto yield_defer = yield_ctx.defer_finished();
            RETURN_IF(!guard.scoped_begin(), (void)0);
            DEFER_GUARD_END(guard);
            {
                auto defer = CancelableDefer([&]() { _running_restore_tasks--; });
                if (_spiller->is_cancel() || !_spiller->task_status().ok()) {
                    return;
                }
                Status res;
                SerdeContext serd_ctx;
                if (!yield_ctx.task_context_data.has_value()) {
                    yield_ctx.task_context_data = std::make_shared<SpillIOTaskContext>();
                }

                auto ctx = std::any_cast<SpillIOTaskContextPtr>(yield_ctx.task_context_data);
                yield_ctx.time_spent_ns = 0;
                yield_ctx.need_yield = false;

                FAIL_POINT_TRIGGER_EXECUTE(spill_restore_sleep, { sleep(10); });

                YieldableRestoreTask task(_stream);
                res = task.do_read(yield_ctx, serd_ctx);

                FAIL_POINT_TRIGGER_EXECUTE(spill_restore_sleep, { sleep(10); });
                // Simulate a non-EOF error coming out of the restore IO task
                // (e.g. ColumnarSerde::deserialize hitting a short read).
                FAIL_POINT_TRIGGER_EXECUTE(spill_restore_error,
                                           { res = Status::InternalError("inject spill_restore_error"); });

                if (yield_ctx.need_yield && !yield_ctx.is_finished()) {
                    COUNTER_UPDATE(_spiller->metrics().restore_task_yield_times, 1);
                    defer.cancel();
                    yield_defer.cancel();
                }

                if (!res.is_ok_or_eof()) {
                    _spiller->update_spilled_task_status(std::move(res));
                }
                _finished_restore_tasks += !res.ok();
            };
        };
        auto yield_func = [&](workgroup::ScanTask&& task) {
            auto ctx = std::any_cast<SpillIOTaskContextPtr>(task.get_work_context().task_context_data);
            TaskExecutor::force_submit(std::move(task));
        };
        auto query_type = state->query_options().query_type;
        auto io_task = workgroup::ScanTask(_spiller->options().wg, std::move(restore_task), std::move(yield_func));
        io_task.set_query_type(query_type);
        RETURN_IF_ERROR(TaskExecutor::submit(std::move(io_task)));
        COUNTER_UPDATE(_spiller->metrics().restore_io_task_count, 1);
        COUNTER_SET(_spiller->metrics().peak_restore_io_task_count, _running_restore_tasks.load());
    }
    return Status::OK();
}

template <class TaskExecutor, class MemGuard>
Status PartitionedSpillerWriter::spill(RuntimeState* state, const ChunkPtr& chunk, MemGuard&& guard) {
    DCHECK(!chunk->is_empty());
    DCHECK(!is_full());

    // the last column was hash column
    auto hash_column = chunk->columns().back();

    Status append_st;
    {
        SCOPED_TIMER(_spiller->metrics().shuffle_timer);
        std::vector<uint32_t> shuffle_result;
        shuffle(shuffle_result, down_cast<SpillHashColumn*>(hash_column->as_mutable_raw_ptr()));
        process_partition_data(chunk, shuffle_result,
                               [&chunk, &append_st](SpilledPartition* partition, const std::vector<uint32_t>& selection,
                                                    int32_t from, int32_t size) {
                                   if (!append_st.ok()) {
                                       return;
                                   }
                                   auto mem_table = partition->spill_writer->mem_table();
                                   // Do not drop this status: a partition whose append failed holds
                                   // fewer rows than num_rows claims, and the restore side trusts
                                   // num_rows.
                                   append_st = mem_table->append_selective(*chunk, selection.data(), from, size);
                                   if (!append_st.ok()) {
                                       return;
                                   }
                                   partition->mem_size = mem_table->mem_usage();
                                   partition->num_rows += size;
                               });
    }
    RETURN_IF_ERROR(append_st);

    DCHECK_EQ(_spiller->spilled_append_rows(), _partition_rows());

    RETURN_IF_ERROR(flush_if_full<TaskExecutor>(state, guard));

    return Status::OK();
}

template <class TaskExecutor, class MemGuard>
Status PartitionedSpillerWriter::flush_if_full(RuntimeState* state, MemGuard&& guard) {
    if (_mem_tracker->consumption() > options().spill_mem_table_bytes_size) {
        return flush<TaskExecutor>(state, false, guard);
    }
    return Status::OK();
}

template <class TaskExecutor, class MemGuard>
Status PartitionedSpillerWriter::flush(RuntimeState* state, bool is_final_flush, MemGuard&& guard) {
    std::vector<SpilledPartition*> splitting_partitions, spilling_partitions;
    RETURN_IF_ERROR(_choose_partitions_to_flush(is_final_flush, splitting_partitions, spilling_partitions));
    if (spilling_partitions.empty() && splitting_partitions.empty()) {
        return Status::OK();
    }

    if (is_final_flush && _running_flush_tasks > 0) {
        _need_final_flush = true;
        return Status::OK();
    }

    std::vector<SpilledPartition*> flushing_partitions;
    flushing_partitions.reserve(spilling_partitions.size() + splitting_partitions.size());
    flushing_partitions.insert(flushing_partitions.end(), splitting_partitions.begin(), splitting_partitions.end());
    flushing_partitions.insert(flushing_partitions.end(), spilling_partitions.begin(), spilling_partitions.end());
    RETURN_IF_ERROR(_pick_and_compact_skew_partitions(flushing_partitions));

    DCHECK_EQ(_running_flush_tasks, 0);
    _running_flush_tasks++;

    auto task = [this, guard = guard, splitting_partitions = std::move(splitting_partitions),
                 spilling_partitions = std::move(spilling_partitions), trace = TraceInfo(state)](auto& yield_ctx) {
        SCOPED_SET_TRACE_INFO({}, trace.query_id, trace.fragment_id);
        auto yield_defer = yield_ctx.defer_finished();
        RETURN_IF(!guard.scoped_begin(), Status::Cancelled("cancelled"));
        DEFER_GUARD_END(guard);
        // concurrency test
        RACE_DETECT(detect_flush);
        auto defer = CancelableDefer([&]() { _spiller->update_spilled_task_status(_decrease_running_flush_tasks()); });

        if (_spiller->is_cancel() || !_spiller->task_status().ok()) {
<<<<<<< HEAD:be/src/exec/spill/spiller.hpp
            return Status::OK();
=======
            // The partitions are not written, yet the completion still lowers running_flush_tasks, so is_full()
            // turns false while their mem tables stay full. Fail the spiller so the sink cannot spill into them or
            // flush them again: the flush already ran skew compaction on them, which drops the hash column of a
            // spiller that is not splittable, and a second compaction would read an aggregate column as the hash.
            _spiller->update_spilled_task_status(Status::Cancelled("cancelled by pipeline"));
            return CompletionDecided(guarded);
>>>>>>> 55c0002 ([BugFix] Stop compacting spilled mem tables again after the spiller is cancelled (#84835)):be/src/compute_env/spill/spiller.hpp
        }
        yield_ctx.time_spent_ns = 0;
        yield_ctx.need_yield = false;
        if (!yield_ctx.task_context_data.has_value()) {
            yield_ctx.task_context_data =
                    SpillIOTaskContextPtr(std::make_shared<PartitionedFlushContext>(_spiller->shared_from_this()));
        }
        _spiller->update_spilled_task_status(
                yieldable_flush_task(yield_ctx, splitting_partitions, spilling_partitions));

        if (yield_ctx.need_yield && !yield_ctx.is_finished()) {
            COUNTER_UPDATE(_spiller->metrics().flush_task_yield_times, 1);
            defer.cancel();
            yield_defer.cancel();
        }
        return Status::OK();
    };
    auto yield_func = [&](workgroup::ScanTask&& task) { TaskExecutor::force_submit(std::move(task)); };
    auto query_type = state->query_options().query_type;
    auto io_task = workgroup::ScanTask(_spiller->options().wg, std::move(task), std::move(yield_func));
    io_task.set_query_type(query_type);
    RETURN_IF_ERROR(TaskExecutor::submit(std::move(io_task)));
    COUNTER_UPDATE(_spiller->metrics().flush_io_task_count, 1);
    COUNTER_SET(_spiller->metrics().peak_flush_io_task_count, _running_flush_tasks.load());

    return Status::OK();
}

} // namespace starrocks::spill