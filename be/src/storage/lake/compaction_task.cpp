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

#include "storage/lake/compaction_task.h"

#include <algorithm>
#include <ctime>

#include "common/config_compaction_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "gen_cpp/lake_types.pb.h"
#include "runtime/runtime_env.h"
#include "storage/compaction_utils.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/tablet_writer.h"
#include "storage/rowset/segment.h"

namespace starrocks::lake {

CompactionTask::CompactionTask(VersionedTablet tablet, std::vector<std::shared_ptr<Rowset>> input_rowsets,
                               CompactionTaskContext* context, std::shared_ptr<const TabletSchema> tablet_schema)
        : _txn_id(context->txn_id),
          _tablet(std::move(tablet)),
          _input_rowsets(std::move(input_rowsets)),
          _mem_tracker(std::make_unique<MemTracker>(MemTrackerType::COMPACTION_TASK, -1,
                                                    "Compaction-" + std::to_string(_tablet.metadata()->id()),
                                                    RuntimeEnv::GetInstance()->compaction_mem_tracker())),
          _context(context),
          _tablet_schema(std::move(tablet_schema)) {}

int32_t CompactionTask::prefetch_blocks_per_segment() const {
#ifdef USE_STAROS
    int64_t blocks = config::lake_compaction_prefetch_window_blocks;
    if (blocks <= 0 || config::starlet_star_cache_block_size_bytes <= 0) {
        return 0;
    }
    // Leave headroom for the read buffers, merge and writer. Count every physical input
    // segment, including non-overlapping segments that may be consumed one at a time.
    const int64_t limit = config::compaction_memory_limit_per_worker;
    if (limit > 0) {
        blocks = std::min(blocks, limit / 8 / config::starlet_star_cache_block_size_bytes);
    }
    int64_t segments = 0;
    for (const auto& rowset : _input_rowsets) {
        segments += rowset->num_segments();
    }
    if (blocks <= 0 || segments <= 0) {
        return 0;
    }
    // Keep at least one block ahead per segment: an input of many small segments would otherwise
    // round its share down to zero and read every block on demand. The budget is then a target: with
    // more segments than blocks the task requests one block per segment, above the budget and the
    // memory cap; the remote I/O scheduler's in-flight limit and retain budget bound what it holds.
    return static_cast<int32_t>(std::max<int64_t>(1, blocks / segments));
#else
    return 0;
#endif
}

int64_t CompactionTask::stream_buffer_size(int64_t num_streams) {
    const int64_t configured = config::lake_compaction_stream_buffer_size_bytes;
    const int64_t mem_limit = config::compaction_memory_limit_per_worker;
    if (configured <= kMinStreamBufferSize || mem_limit <= 0 || num_streams <= 0) {
        return configured;
    }
    return std::clamp<int64_t>(mem_limit / 2 / num_streams, kMinStreamBufferSize, configured);
}

int64_t CompactionTask::stream_buffer_size_for_pass(int64_t num_streams) {
    const int64_t buffer_size = stream_buffer_size(num_streams);
    if (buffer_size < config::lake_compaction_stream_buffer_size_bytes) {
        _context->stats->stream_buffer_shrunk_passes++;
        VLOG(1) << "Compaction read buffer shrunk. tablet: " << _tablet.id() << ", txn: " << _txn_id
                << ", streams: " << num_streams << ", buffer: " << buffer_size
                << ", configured: " << config::lake_compaction_stream_buffer_size_bytes;
    }
    return buffer_size;
}

int32_t CompactionTask::chunk_size_with_held_segments(int64_t held_segments_bytes, int64_t total_num_rows,
                                                      int64_t total_mem_footprint, size_t source_num,
                                                      int64_t stream_buffer_bytes) {
    // The read buffers are allocated whatever the chunk size is, so they come off the budget first.
    // stream_buffer_size() keeps them within half of it unless its floor kicks in; even then leave
    // the chunk a quarter, so a huge fan-in degrades to small chunks rather than one-row reads.
    const int64_t worker_limit = config::compaction_memory_limit_per_worker;
    const int64_t mem_limit =
            worker_limit <= 0 ? worker_limit : std::max(worker_limit - stream_buffer_bytes, worker_limit / 4);
    const int32_t config_chunk_size = config::lake_compaction_chunk_size;
    // Baseline for judging how much holding shrinks the read chunk. A non-positive limit means
    // "no memory cap", even when segment metadata remains resident.
    const int32_t unheld_chunk_size = CompactionUtils::get_read_chunk_size(mem_limit, config_chunk_size, total_num_rows,
                                                                           total_mem_footprint, source_num);
    if (mem_limit <= 0) {
        return unheld_chunk_size;
    }

    const auto chunk_size_for_resident_segments = [&](int64_t resident_bytes) -> int32_t {
        const int64_t remaining = mem_limit - resident_bytes;
        // A memo can retain segments even after holding is disabled. An exhausted budget must
        // produce the smallest read chunk, not the unlimited sizing a non-positive limit selects.
        return remaining > 0 ? CompactionUtils::get_read_chunk_size(remaining, config_chunk_size, total_num_rows,
                                                                    total_mem_footprint, source_num)
                             : 1;
    };
    if (!_hold_input_segments) {
        return chunk_size_for_resident_segments(held_segments_bytes);
    }

    const int32_t held_chunk_size = chunk_size_for_resident_segments(held_segments_bytes);
    // Holding buys one segment load for the whole task; it is not worth an order-of-magnitude
    // smaller read chunk (that many more iterations, and at the floor a single row per read).
    if (held_chunk_size >= std::max<int32_t>(2, unheld_chunk_size / kMaxHeldChunkShrink)) {
        return held_chunk_size;
    }
    LOG(WARNING) << "Compaction input segments do not leave a workable read budget, falling back to the metadata "
                    "cache. tablet: "
                 << _tablet.id() << ", txn: " << _txn_id << ", held bytes: " << held_segments_bytes
                 << ", budget: " << mem_limit << ", chunk size held/unheld: " << held_chunk_size << "/"
                 << unheld_chunk_size;
    for (auto& rowset : _input_rowsets) {
        rowset->release_held_segments();
    }
    _hold_input_segments = false;
    // get_segments_checked() may still own the same segments for flat-JSON inspection. Only the
    // bytes actually released are available to the read buffers, both now and on later passes.
    int64_t retained_segments_bytes = 0;
    for (const auto& rowset : _input_rowsets) {
        retained_segments_bytes += rowset->held_segments_bytes();
    }
    return chunk_size_for_resident_segments(retained_segments_bytes);
}

int64_t CompactionTask::num_rows_for_chunk_size(const Rowset& rowset, const std::vector<SegmentPtr>& segments) {
    if (!rowset.is_segment_range_mode()) {
        return rowset.num_rows();
    }
    int64_t num_rows = 0;
    for (const auto& segment : segments) {
        // A lost segment (experimental_lake_ignore_lost_segment) is a null slot, which adds no footprint either.
        if (segment != nullptr) {
            num_rows += segment->num_rows();
        }
    }
    return num_rows;
}

Status CompactionTask::execute_index_major_compaction(TxnLogPB* txn_log) {
    if (_tablet.get_schema()->keys_type() == KeysType::PRIMARY_KEYS) {
        SCOPED_RAW_TIMER(&_context->stats->pk_sst_merge_ns);
        auto metadata = _tablet.metadata();
        if (metadata->enable_persistent_index() &&
            metadata->persistent_index_type() == PersistentIndexTypePB::CLOUD_NATIVE) {
            // For parallel compaction subtasks, skip SST compaction here.
            // SST compaction will be executed once after all subtasks complete,
            // in TabletParallelCompactionManager::get_merged_txn_log.
            // This avoids multiple subtasks competing to compact the same SST files.
            if (_context->subtask_id >= 0) {
                return Status::OK();
            }
            // The index sstables are read here and by the merge tasks this starts, on their own pool: as this
            // compaction.
            ScopedRemoteReadContext remote_read_scope(remote_read_context());
            RETURN_IF_ERROR(_tablet.tablet_manager()->primary_key_mgr()->execute_index_major_compaction(
                    metadata, txn_log, _context->is_unshare));
            if (txn_log->has_op_compaction() && !txn_log->op_compaction().input_sstables().empty()) {
                size_t total_input_sstable_file_size = 0;
                for (const auto& input_sstable : txn_log->op_compaction().input_sstables()) {
                    total_input_sstable_file_size += input_sstable.filesize();
                }
                _context->stats->input_file_size += total_input_sstable_file_size;
            }
            return Status::OK();
        }
    }
    return Status::OK();
}

Status CompactionTask::fill_compaction_segment_info(TxnLogPB_OpCompaction* op_compaction, TabletWriter* writer) {
    if (_context->is_base_compaction) {
        op_compaction->set_base_compaction_time(time(nullptr));
    }
    for (auto& rowset : _input_rowsets) {
        op_compaction->add_input_rowsets(rowset->id());
    }

    // check last rowset whether this is a partial compaction
    if (_tablet_schema->keys_type() != KeysType::PRIMARY_KEYS && _input_rowsets.size() > 0 &&
        _input_rowsets.back()->partial_segments_compaction()) {
        uint64_t uncompacted_num_rows = 0;
        uint64_t uncompacted_data_size = 0;
        RETURN_IF_ERROR(_input_rowsets.back()->add_partial_compaction_segments_info(
                op_compaction, writer, uncompacted_num_rows, uncompacted_data_size));
        op_compaction->mutable_output_rowset()->set_num_rows(writer->num_rows() + uncompacted_num_rows);
        op_compaction->mutable_output_rowset()->set_data_size(writer->data_size() + uncompacted_data_size);
        op_compaction->mutable_output_rowset()->set_overlapped(true);
    } else {
        op_compaction->set_new_segment_offset(0);
        for (const auto& file : writer->segments()) {
            uint32_t segment_idx = op_compaction->output_rowset().segment_metas_size();
            file.to_proto(segment_idx, op_compaction->mutable_output_rowset()->add_segment_metas());
        }
        op_compaction->set_new_segment_count(writer->segments().size());
        op_compaction->mutable_output_rowset()->set_num_rows(writer->num_rows());
        op_compaction->mutable_output_rowset()->set_data_size(writer->data_size());
        op_compaction->mutable_output_rowset()->set_overlapped(false);
        op_compaction->mutable_output_rowset()->set_next_compaction_offset(0);
        for (auto& sst : writer->ssts()) {
            to_file_meta_pb(sst, op_compaction->add_ssts());
        }
        for (auto& sst_range : writer->sst_ranges()) {
            op_compaction->add_sst_ranges()->CopyFrom(sst_range);
        }
        // Record lcrm file metadata in transaction log if it exists
        // WHY: During parallel pk index execution, mapper files are stored on remote storage
        // (.lcrm extension). Recording metadata in txn log enables:
        // 1. Light publish optimization - skip re-reading compaction data during publish
        // 2. Performance - file size avoids expensive S3/HDFS get_size() calls
        // 3. Lifecycle management - metadata tracked for proper GC cleanup
        // CONSTRAINT: Only applies to remote storage files (.lcrm), not local files (.crm)
        if (is_lcrm(writer->lcrm_file().path)) {
            to_file_meta_pb(writer->lcrm_file(), op_compaction->mutable_lcrm_file());
        }
    }
    // Fresh uid: a compaction output is a new logical rowset and must not dedup
    // with the input rowsets it supersedes (it leaves their split family). Use
    // set_ (always re-mint), not ensure_ (mint-if-absent): the output is derived
    // from inputs, so it must never alias an input's uid even if one is ever
    // copied in. Matches tablet_parallel_compaction_manager's merged output.
    tablet_reshard_helper::set_rowset_uid(op_compaction->mutable_output_rowset());
    return Status::OK();
}

CompactionTask::SstStats CompactionTask::compute_sst_stats(const std::vector<FileInfo>& writer_ssts,
                                                           const TxnLogPB* txn_log) {
    SstStats stats;
    // SST output from eager PK index build
    stats.output_files = static_cast<int32_t>(writer_ssts.size());
    for (const auto& sst : writer_ssts) {
        stats.output_bytes += sst.size.value_or(0);
    }
    // SST input/output from PK index major compaction
    if (txn_log != nullptr && txn_log->has_op_compaction()) {
        const auto& op = txn_log->op_compaction();
        stats.input_files = op.input_sstables_size();
        for (const auto& sst : op.input_sstables()) {
            stats.input_bytes += sst.filesize();
        }
        for (const auto& sst : op.output_sstables()) {
            stats.output_files += 1;
            stats.output_bytes += sst.filesize();
        }
        if (op.has_output_sstable()) {
            stats.output_files += 1;
            stats.output_bytes += op.output_sstable().filesize();
        }
    }
    return stats;
}

void CompactionTask::collect_sst_stats(const TabletWriter* writer, const TxnLogPB* txn_log) {
    auto stats = compute_sst_stats(writer->ssts(), txn_log);
    _sst_input_files = stats.input_files;
    _sst_input_bytes = stats.input_bytes;
    _sst_output_files = stats.output_files;
    _sst_output_bytes = stats.output_bytes;
}

bool CompactionTask::should_enable_pk_index_eager_build(int64_t input_bytes) {
    if (_tablet.get_schema()->keys_type() != KeysType::PRIMARY_KEYS) {
        return false;
    }
    // Eager PK index build only works when all conditions are met:
    // 1. whether use cloud native index
    // 2. whether input_bytes is large enough
    auto metadata = _tablet.metadata();
    bool use_cloud_native_index = metadata->enable_persistent_index() &&
                                  metadata->persistent_index_type() == PersistentIndexTypePB::CLOUD_NATIVE;
    return use_cloud_native_index && input_bytes >= config::pk_index_eager_build_threshold_bytes;
}

} // namespace starrocks::lake
