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

#include <memory>
#include <optional>
#include <set>
#include <utility>
#include <vector>

#include "common/column_id.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"
#include "runtime/mem_pool.h"
#include "storage/delete_predicates.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/tablet_reader_params.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/range.h"
#include "types_fwd.h"

namespace starrocks {
namespace io {
class CacheWarmHandle;
}
class OlapTuple;

class Chunk;
class ChunkIterator;
class ColumnPredicate;
struct RowSourceMask;
class RowSourceMaskBuffer;
class SeekRange;
class SeekTuple;
class Segment;
class TabletSchema;
class TabletMetadataPB;
class RowsetReadOptions;

namespace lake {

struct PreparedTabletReadState;
class Rowset;
class TabletManager;

// Set difference lhs - rhs over two sorted, internally non-overlapping sparse ranges. Used by the
// prepared-split refine path to compute the REFINED coverage (pruned - already-allocated-coarse).
// Declared here so it can be unit-tested directly (the definition lives in tablet_reader.cpp).
SparseRange<> subtract_sparse_ranges(const SparseRange<>& lhs, const SparseRange<>& rhs);

// Column ids the tablet's delete predicates evaluate; mirrors TabletReader::init_delete_predicates, which
// filters neither by version nor by key column, so a caller keeping them out of the unused-output set cannot
// disagree with what the reader reads.
Status delete_predicate_column_ids(const TabletMetadataPB& metadata, const TabletSchema& schema,
                                   std::set<ColumnId>* column_ids);

// Whether warm_column_index_pages() and warm_column_row_pages() may start any fill with |lake_io_opts|.
bool should_warm_lookup_pages(const LakeIOOptions& lake_io_opts);
// lake_scan_warm_index for a reader that is not a TabletReader scan, such as the row lookups of a global late
// materialization: starts filling the local cache with the ordinal index roots of |cids| in |segment| and the
// dictionary pages of those whose data pages are all dictionary-encoded, without waiting for them. Appends the handles
// of the fills to |handles|: keep them until the reads are done, or a fill nobody waits for may not start.
void warm_column_index_pages(const std::shared_ptr<Segment>& segment, const TabletSchema& tablet_schema,
                             const std::vector<ColumnId>& cids, const LakeIOOptions& lake_io_opts,
                             std::vector<std::shared_ptr<io::CacheWarmHandle>>* handles);
// For the same readers, once those index fills have been asked for: loads the ordinal indexes of |cids| in |segment|
// (joining the fills) and starts filling the data pages that hold |rows|, and the dictionary pages of the dict-encoded
// columns, without waiting for them. Appends the handles of the fills to |handles|.
void warm_column_row_pages(const std::shared_ptr<Segment>& segment, const TabletSchema& tablet_schema,
                           const std::vector<ColumnId>& cids, const SparseRange<>& rows,
                           const LakeIOOptions& lake_io_opts,
                           std::vector<std::shared_ptr<io::CacheWarmHandle>>* handles);

class TabletReader final : public ChunkIterator {
    using Chunk = starrocks::Chunk;
    using ChunkIteratorPtr = starrocks::ChunkIteratorPtr;
    using ColumnPredicate = starrocks::ColumnPredicate;
    using DeletePredicates = starrocks::DeletePredicates;
    using RowsetPtr = std::shared_ptr<Rowset>;
    using RowSourceMask = starrocks::RowSourceMask;
    using RowSourceMaskBuffer = starrocks::RowSourceMaskBuffer;
    using Schema = starrocks::Schema;
    using SeekRange = starrocks::SeekRange;
    using SeekTuple = starrocks::SeekTuple;
    using TabletReaderParams = starrocks::TabletReaderParams;

public:
    TabletReader(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> metadata, Schema schema);
    TabletReader(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> metadata, Schema schema,
                 bool need_split, bool could_split_physically);
    TabletReader(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> metadata, Schema schema,
                 bool need_split, bool could_split_physically, std::vector<RowsetPtr> rowsets);
    TabletReader(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> metadata, Schema schema,
                 std::vector<RowsetPtr> rowsets, std::shared_ptr<const TabletSchema> tablet_schema);
    TabletReader(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> metadata, Schema schema,
                 std::vector<RowsetPtr> rowsets, bool is_key, RowSourceMaskBuffer* mask_buffer,
                 std::shared_ptr<const TabletSchema> tablet_schema, RowSourceMaskBuffer* selection_buffer = nullptr);
    ~TabletReader() override;

    DISALLOW_COPY_AND_MOVE(TabletReader);

    void set_is_asc_hint(bool is_asc) { _is_asc_hint = is_asc; }

    Status prepare();

    // Precondition: the last method called must have been `prepare()`.
    Status open(const TabletReaderParams& read_params);

    // Adds what the reused segment iterators of the scans since the last call have read to stats(): they are not
    // closed between the scans they serve. Only the slots those scans used are visited; the others have not read since
    // their own last flush.
    void flush_reusable_iterator_io_stats();

    void close() override;

    const OlapReaderStatistics& stats() const;
    // Snapshot only the counters consumed by CompactionTaskStats::collect().
    const OlapReaderStatistics& compaction_stats() const;
    OlapReaderStatistics* mutable_stats() { return &_stats; }
    void reset_stats();

    struct RealtimeStats {
        int64_t raw_rows_read = 0;
        int64_t bytes_read = 0;
        int64_t decompress_ns = 0;
        int64_t vec_cond_ns = 0;
        int64_t del_filter_ns = 0;
        int64_t rows_del_filtered_after_read = 0;
        // Includes the remote bytes read while preparing splits, see remote_bytes_read_with_prepare().
        int64_t remote_bytes_read = 0;
        int64_t compressed_bytes_read_local_disk = 0;
    };
    RealtimeStats realtime_stats() const;

    size_t merged_rows() const override { return _collect_iter->merged_rows(); }

    void set_tablet(std::shared_ptr<VersionedTablet> tablet) { _tablet = std::move(tablet); }

    void set_tablet_schema(std::shared_ptr<const TabletSchema> tablet_schema) {
        _tablet_schema = std::move(tablet_schema);
    }

    void get_split_tasks(std::vector<pipeline::ScanSplitContextPtr>* split_tasks) { split_tasks->swap(_split_tasks); }

    static Status parse_seek_range(const TabletSchema& tablet_schema,
                                   TabletReaderParams::RangeStartOperation range_start_op,
                                   TabletReaderParams::RangeEndOperation range_end_op,
                                   const std::vector<OlapTuple>& range_start_key,
                                   const std::vector<OlapTuple>& range_end_key, std::vector<SeekRange>* ranges,
                                   MemPool* mempool);

protected:
    Status do_get_next(Chunk* chunk) override;
    Status do_get_next(Chunk* chunk, std::vector<uint64_t>* rssid_rowids) override;
    Status do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks) override;
    Status do_get_next(Chunk* chunk, std::vector<RowSourceMask>* source_masks,
                       std::vector<uint64_t>* rssid_rowids) override;

private:
    using PredicateList = std::vector<const ColumnPredicate*>;
    using PredicateMap = std::unordered_map<ColumnId, PredicateList>;

    // Adds the reads the tablet preparation made, collected in |prepare_stats|, to the TabletPrepare statistics.
    void record_tablet_prepare_stats(const OlapReaderStatistics& prepare_stats);
    // Both add the reads they make to |prepare_stats|.
    // With a non-null |prune_tree|, a segment SegmentMetadataFilter excludes by it is not opened: its slot stays
    // nullptr.
    Status build_prepared_tablet_read_state(const TabletReaderParams& params, PreparedTabletReadState* state,
                                            OlapReaderStatistics* prepare_stats,
                                            const PredicateTree* prune_tree = nullptr);
    Status build_initial_coarse_split_tasks(const TabletReaderParams& params,
                                            const RowsetReadOptions& rowset_read_options,
                                            const LakeIOOptions& lake_io_opts,
                                            const PreparedTabletReadStatePtr& prepared_tablet_read_state,
                                            OlapReaderStatistics* prepare_stats);
    // Counts in SegmentsMetadataFiltered and SegmentMetadataFilterRows the segments of |state| that were not opened
    // because SegmentMetadataFilter excludes them by |prune_tree|, for a split plan none of whose splits reports them.
    void count_metadata_filtered_segments(const PreparedTabletReadState& state, const PredicateTree* prune_tree);
    Status refine_initial_coarse_split_and_append_refined_tasks(const TabletReaderParams& params,
                                                                RowidRangeOptionPtr* local_rowid_range);
    Status get_segment_iterators(const TabletReaderParams& params, std::vector<ChunkIteratorPtr>* iters);
    // lake_scan_warm_index: starts warming the index pages the query scan of |state| reads next, without waiting.
    // Stops issuing fills once the query of |params| is cancelled.
    void warm_index_pages(PreparedTabletReadState* state, const TabletReaderParams& params,
                          const RowsetReadOptions& options, const LakeIOOptions& lake_io_opts);
    Status init_rowset_read_options(const TabletReaderParams& params, RowsetReadOptions* options);
    Status init_rowset_read_options_for_split(const TabletReaderParams& params, RowsetReadOptions* options,
                                              LakeIOOptions* lake_io_opts);

    Status init_predicates(const TabletReaderParams& read_params);
    Status init_delete_predicates(const TabletReaderParams& read_params, DeletePredicates* dels);

    Status init_collector(const TabletReaderParams& read_params);
    // Whether init_collector() unions the segment iterators with lake_scan_read_ahead_segments.
    bool union_reads_ahead(const TabletReaderParams& params) const;
    Status init_compaction_column_paths(const TabletReaderParams& read_params);

    static Status to_seek_tuple(const TabletSchema& tablet_schema, const OlapTuple& input, SeekTuple* tuple,
                                MemPool* mempool);

    TabletManager* _tablet_mgr;
    std::shared_ptr<const TabletMetadataPB> _tablet_metadata;
    std::shared_ptr<const TabletSchema> _tablet_schema;

    // _rowsets is specified in the constructor when compaction
    bool _rowsets_inited = false;
    std::vector<RowsetPtr> _rowsets;
    std::vector<SegmentSharedPtr> _segments;
    std::vector<std::vector<ChunkIteratorPtr>> _reusable_rowset_iterators;
    // (rowset, segment) of the reusable slots used since the last flush_reusable_iterator_io_stats().
    std::vector<std::pair<size_t, size_t>> _used_reusable_slots;
    std::shared_ptr<ChunkIterator> _collect_iter;
    // lake_scan_warm_index for a non-split query scan: the segments it opened once and warmed, which its rowset
    // iterators reuse, and the warm handles. Released by close() or the next open().
    PreparedTabletReadStatePtr _nosplit_warm_state;

    DeletePredicates _delete_predicates;
    PredicateList _predicate_free_list;

    OlapReaderStatistics _stats;
    // A SegmentIterator retains its stats pointer after rowset->read() returns. Keep each parallel
    // rowset's statistics alive until the reader and its iterators are finished.
    std::vector<std::unique_ptr<OlapReaderStatistics>> _parallel_rowset_stats;
    mutable OlapReaderStatistics _combined_stats;
    mutable OlapReaderStatistics _compaction_stats;

    MemPool _mempool;
    ObjectPool _obj_pool;

    // Cached parse_seek_range() result, reused across this reader's per-split reopens: the seek range
    // derives only from the tablet schema and scan-constant key ranges, so it is invariant across reopens
    // (runtime filters narrow rows separately). Its datums live in _mempool, so declare it after _mempool.
    std::optional<std::vector<SeekRange>> _cached_seek_ranges;

    bool _is_asc_hint = true;
    // Set by init_collector() from union_reads_ahead(): the union reads ahead across the segments, so every rowset
    // returns one iterator per segment.
    bool _union_reads_ahead = false;

    // used for vertical compaction
    bool _is_vertical_merge = false;
    bool _is_key = false;
    RowSourceMaskBuffer* _mask_buffer = nullptr;
    RowSourceMaskBuffer* _selection_buffer = nullptr;

    std::shared_ptr<VersionedTablet> _tablet;

    // used for table internal parallel
    bool _need_split = false;
    bool _could_split_physically = false;
    std::vector<pipeline::ScanSplitContextPtr> _split_tasks;
};

} // namespace lake
} // namespace starrocks
