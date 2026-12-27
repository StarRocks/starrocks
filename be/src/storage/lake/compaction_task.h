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

#include <atomic>
#include <functional>
#include <ostream>

#include "column/column_access_path.h"
#include "common/status.h"
#include "compaction_task_context.h"
#include "fs/fs.h"
#include "runtime/mem_tracker.h"
#include "storage/lake/types_fwd.h"
#include "storage/lake/versioned_tablet.h"

namespace starrocks {
class TxnLogPB;
class TxnLogPB_OpCompaction;
} // namespace starrocks

namespace starrocks::lake {

class Rowset;
class TabletWriter;

class CompactionTask {
public:
    // Holding the input set is worth at most this factor of read-chunk shrink; past it the task
    // stops holding. See chunk_size_with_held_segments().
    static constexpr int32_t kMaxHeldChunkShrink = 8;

    // Floor for the per-stream read buffer chosen by stream_buffer_size(). Below this a remote read
    // spends more on request overhead than it saves in memory.
    static constexpr int64_t kMinStreamBufferSize = 64 * 1024;

    // Read buffer for each of the `num_streams` (input source, column) streams one read pass keeps
    // open at once. Every stream gets its own buffer, so with the configured
    // lake_compaction_stream_buffer_size_bytes a backlog of hundreds of input segments alone costs
    // gigabytes -- far past compaction_memory_limit_per_worker, which only sizes the read chunk. The
    // buffers are shrunk to share half of that budget, but never below kMinStreamBufferSize and never
    // above the configured size. A non-positive budget or configured size is returned unchanged.
    static int64_t stream_buffer_size(int64_t num_streams);

    // CancelFunc is a function that used to tell the compaction task whether the task
    // should be cancelled.
    using CancelFunc = std::function<Status()>;

    explicit CompactionTask(VersionedTablet tablet, std::vector<std::shared_ptr<Rowset>> input_rowsets,
                            CompactionTaskContext* context, std::shared_ptr<const TabletSchema> tablet_schema);
    virtual ~CompactionTask() = default;

    virtual Status execute(CancelFunc cancel_func, ThreadPool* flush_pool = nullptr) = 0;

    Status execute_index_major_compaction(TxnLogPB* txn_log);

    inline static const CancelFunc kNoCancelFn = []() { return Status::OK(); };
    inline static const CancelFunc kCancelledFn = []() { return Status::Aborted(""); };

    Status fill_compaction_segment_info(TxnLogPB_OpCompaction* op_compaction, TabletWriter* writer);

    bool should_enable_pk_index_eager_build(int64_t input_bytes);

    // SST stats result from compute_sst_stats
    struct SstStats {
        int32_t input_files = 0;
        int64_t input_bytes = 0;
        int32_t output_files = 0;
        int64_t output_bytes = 0;
    };

    // Compute SST stats from writer's sst list and txn_log's compaction operation.
    // This is a static method for testability.
    static SstStats compute_sst_stats(const std::vector<FileInfo>& writer_ssts, const TxnLogPB* txn_log);

    // Collect SST stats from eager build (writer) and major compaction (txn_log),
    // to be used when recording tablet write log.
    void collect_sst_stats(const TabletWriter* writer, const TxnLogPB* txn_log);

    int32_t sst_input_files() const { return _sst_input_files; }
    int64_t sst_input_bytes() const { return _sst_input_bytes; }
    int32_t sst_output_files() const { return _sst_output_files; }
    int64_t sst_output_bytes() const { return _sst_output_bytes; }

protected:
    int32_t prefetch_blocks_per_segment() const;

    // Remote reads of this task are one background flow of the remote I/O scheduler.
    RemoteReadContext remote_read_context() const {
        return RemoteReadContext::for_background(RemoteReadContext::Workload::COMPACTION,
                                                 static_cast<uint64_t>(_txn_id));
    }

    // Read chunk size for this phase, deciding at the same time whether the held input set may stay.
    // The held set is resident for the whole task, so it comes out of the same per-worker budget the
    // read buffers are sized from -- but only up to a point: past it, holding starves the chunk
    // sizing (get_read_chunk_size divides what is left by the per-row footprint, so an exhausted
    // budget yields a one-row chunk and the task crawls) while pinning memory the metadata-cache LRU
    // cannot reclaim. When holding would shrink the chunk that far, this releases the held sets and
    // clears `_hold_input_segments`, so the shared metadata cache carries cross-pass reuse again --
    // the behaviour from before hold_segments existed. Segments retained by the flat-JSON memo
    // remain charged after this fallback and on subsequent passes; only released bytes become
    // available to the read buffers.
    // `stream_buffer_bytes` is what the pass's read buffers take (streams * stream buffer size); it
    // comes off the budget before anything else is sized from it.
    int32_t chunk_size_with_held_segments(int64_t held_segments_bytes, int64_t total_num_rows,
                                          int64_t total_mem_footprint, size_t source_num,
                                          int64_t stream_buffer_bytes = 0);

    // The rows of `rowset` that its read chunk is sized with, `segments` being what rowset->segments() loaded for
    // the pass, whose footprint the chunk is sized from. A segment-range rowset (one subtask of a large rowset that
    // parallel compaction split by segments) loads only its own segments, so it counts their rows: its num_rows()
    // counts every segment of the rowset, and would make a row look as many times smaller as the rowset has more
    // segments than the subtask reads. Any other rowset counts num_rows().
    static int64_t num_rows_for_chunk_size(const Rowset& rowset, const std::vector<SegmentPtr>& segments);

    // stream_buffer_size() for a pass over `num_streams` streams; also counts in the task stats the
    // passes that had to shrink below the configured size.
    int64_t stream_buffer_size_for_pass(int64_t num_streams);

    int64_t _txn_id;
    VersionedTablet _tablet;
    std::vector<std::shared_ptr<Rowset>> _input_rowsets;
    // Snapshot of config::lake_compaction_hold_input_segments, taken once at the top of execute().
    // The config is mutable, and every phase of the task must agree on it: a flip mid-task would
    // leave the remaining phases with neither the held segments nor a filled metadata cache.
    // chunk_size_with_held_segments() may clear it -- see there.
    bool _hold_input_segments = false;
    // Read buffer for every stream of the current read pass, chosen by stream_buffer_size_for_pass()
    // when the pass sizes its chunk, so the chunk sizing and the reader it feeds agree.
    int64_t _stream_buffer_size = 0;
    std::unique_ptr<MemTracker> _mem_tracker = nullptr;
    CompactionTaskContext* _context;
    std::shared_ptr<const TabletSchema> _tablet_schema;
    // for flat json used
    std::vector<std::unique_ptr<ColumnAccessPath>> _column_access_paths;

    // PK index SST stats collected from eager build and major compaction
    int32_t _sst_input_files = 0;
    int64_t _sst_input_bytes = 0;
    int32_t _sst_output_files = 0;
    int64_t _sst_output_bytes = 0;
};

} // namespace starrocks::lake
