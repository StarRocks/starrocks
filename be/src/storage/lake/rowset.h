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
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "common/statusor.h"
#include "gen_cpp/lake_types.pb.h"
#include "storage/lake/tablet.h"
#include "storage/lake/types_fwd.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/rowset/base_rowset.h"
#include "storage/seek_range.h"
#include "storage_primitive/range.h"

namespace starrocks {
class DisjunctivePredicates;
namespace io {
class CacheWarmHandle;
}
class RowsetReadOptions;
class SegmentReadOptions;
} // namespace starrocks

namespace starrocks::lake {

class CompactionDelvecHolder;

class MetaFileBuilder;
class TabletManager;
class TabletWriter;

struct PreparedSegmentReadState {
    // The seed folds every page filter (zonemap, bloom filter) into pruned_scan_range, so reusing
    // children apply it directly without re-running any page filter.
    SparseRangePtr pruned_scan_range;
<<<<<<< HEAD
=======
    std::shared_ptr<const PredicateCacheIndexProof> predicate_cache_index_proof;
    bool bm25_match_filtered = false;
>>>>>>> approved-change
    std::atomic<bool> pruned_scan_range_cache_disabled{false};
    std::atomic<bool> pruned_scan_range_ready{false};

    bool has_pruned_scan_range() const {
        return !pruned_scan_range_cache_disabled.load(std::memory_order_acquire) &&
               pruned_scan_range_ready.load(std::memory_order_acquire) && pruned_scan_range != nullptr;
    }

<<<<<<< HEAD
    void publish_pruned_scan_range(SparseRangePtr range) {
        pruned_scan_range = std::move(range);
=======
    void publish_pruned_scan_range(SparseRangePtr range,
                                   std::shared_ptr<const PredicateCacheIndexProof> proof = nullptr,
                                   bool match_filtered = false) {
        pruned_scan_range = std::move(range);
        predicate_cache_index_proof = std::move(proof);
        bm25_match_filtered = match_filtered;
>>>>>>> approved-change
        pruned_scan_range_ready.store(true, std::memory_order_release);
    }

    void clear_pruned_scan_range() {
        pruned_scan_range_ready.store(false, std::memory_order_release);
        pruned_scan_range.reset();
<<<<<<< HEAD
=======
        bm25_match_filtered = false;
        predicate_cache_index_proof.reset();
>>>>>>> approved-change
    }

    void disable_pruned_scan_range_cache() {
        // Flag only; must not clear the cache here (sibling split readers read it lock-free).
        pruned_scan_range_cache_disabled.store(true, std::memory_order_release);
    }

    // Rowid equivalents of RowsetReadOptions::ranges and the rowset's tablet range
    // (SegmentReadOptions::tablet_range derived from get_seek_range()).
    // Children reuse them to avoid repeating short-key index lookups.
    std::vector<std::optional<Range<rowid_t>>> seek_ranges_rowid_bounds;
    std::optional<Range<rowid_t>> tablet_range_rowid_bounds;
    std::atomic<bool> rowid_bounds_cache_disabled{false};
    std::atomic<bool> rowid_bounds_cache_ready{false};

    bool has_rowid_bounds_cache() const {
        return !rowid_bounds_cache_disabled.load(std::memory_order_acquire) &&
               rowid_bounds_cache_ready.load(std::memory_order_acquire);
    }

    void publish_rowid_bounds_cache(std::vector<std::optional<Range<rowid_t>>>&& seek_range_bounds,
                                    std::optional<Range<rowid_t>> tablet_range_bound) {
        seek_ranges_rowid_bounds = std::move(seek_range_bounds);
        tablet_range_rowid_bounds = std::move(tablet_range_bound);
        rowid_bounds_cache_ready.store(true, std::memory_order_release);
    }

    void clear_rowid_bounds_cache() {
        rowid_bounds_cache_ready.store(false, std::memory_order_release);
        seek_ranges_rowid_bounds.clear();
        tablet_range_rowid_bounds.reset();
    }

    void disable_rowid_bounds_cache() {
        // Flag only; see disable_pruned_scan_range_cache.
        rowid_bounds_cache_disabled.store(true, std::memory_order_release);
    }

    void disable_runtime_filter_dependent_cache() {
        disable_pruned_scan_range_cache();
        disable_rowid_bounds_cache();
    }

    // State shared by coarse rowid range tasks and refined rowid range tasks.
    // Coarse range issuing fields are protected by |coarse_range_lock|.
    std::mutex coarse_range_lock;
    SparseRange<> coarse_scan_range;
    SparseRangeIterator<> coarse_scan_range_iter;
    SparseRange<> allocated_coarse_ranges;
    bool coarse_split_allocation_closed = false;
};

struct PreparedTabletReadState {
    std::vector<RowsetPtr> rowsets;
    std::vector<std::vector<SegmentPtr>> rowset_segments;
    std::vector<std::vector<PreparedSegmentReadStatePtr>> rowset_prepared_states;
    // lake_scan_warm_index: the cache fills started for the index pages of these segments. A segment's index pages
    // are read when the scan reaches that segment, which for the last segments of a long scan is near its end, and
    // dropping a handle withdraws its fills that no reader has joined yet. So the handles are held as long as this
    // state: until the last split that shares it, or the close of a non-split reader. A finished fill holds no data
    // (the warm files are not retainable), so holding its handle costs only the handle.
    std::vector<std::shared_ptr<io::CacheWarmHandle>> index_warm_handles;
    // Per rowset, whether all its segments were open in the metadata cache before the state opened them. Filled only
    // when the state opens the segments in parallel (lake_scan_parallel_segment_open), empty otherwise.
    std::vector<bool> cached_rowsets;

    void disable_runtime_filter_dependent_cache() {
        for (const auto& prepared_states : rowset_prepared_states) {
            for (const auto& segment_state : prepared_states) {
                if (segment_state != nullptr) {
                    segment_state->disable_runtime_filter_dependent_cache();
                }
            }
        }
    }
};

// The current schema of |tablet_metadata|, looked up in GlobalTabletSchemaMap by the first get() and kept after that.
// Rowset::get_seek_range() needs it only to decode a range bound wider than the decoding schema's sort key. That map
// picks its lock by schema id, so every tablet of a table shares the lock, and each lookup also compares the unique
// ids of all columns. Rowset::get_rowsets() hands one holder to all the Rowsets it builds that can decode a seek
// range, so a read looks the current schema up at most once, however many of its rowsets need it.
class CurrentTabletSchemaHolder {
public:
    explicit CurrentTabletSchemaHolder(TabletMetadataPtr tablet_metadata)
            : _tablet_metadata(std::move(tablet_metadata)) {}

    DISALLOW_COPY_AND_MOVE(CurrentTabletSchemaHolder);

    // Thread-safe: split readers decode the seek ranges of shared Rowsets concurrently.
    const TabletSchemaCSPtr& get();

    const TabletMetadataPtr& tablet_metadata() const { return _tablet_metadata; }

private:
    const TabletMetadataPtr _tablet_metadata;
    std::once_flag _once;
    TabletSchemaCSPtr _schema;
};

class Rowset : public BaseRowset {
public:
    // One Rowset per rowset of |tablet_metadata|. Rowsets written with the same schema share one TabletSchema,
    // looked up in GlobalTabletSchemaMap once per call. The Rowsets that can decode a seek range share one
    // CurrentTabletSchemaHolder; a tablet without ranges creates none.
    static std::vector<RowsetPtr> get_rowsets(TabletManager* tablet_mgr, const TabletMetadataPtr& tablet_metadata);

    // Does NOT take the ownership of |tablet_mgr| and |metadata|.
    explicit Rowset(TabletManager* tablet_mgr, int64_t tablet_id, const RowsetMetadataPB* metadata, int index,
                    TabletSchemaPtr tablet_schema);

    // Create a Rowset based on the rowset metadata of index |rowset_index| saved in the tablet metadata
    // pointed by |tablet_metadata|.
    //
    // |tablet_schema| is the schema the rowset was written with. When it is nullptr, the constructor looks
    // it up in GlobalTabletSchemaMap.
    //
    // Note: the caller must ensure that the object pointed by |tablet_metadata| will not be updated during
    // the lifecycle of this Rowset, otherwise the behavior is undefined.
    //
    // |current_tablet_schema| lets Rowsets of the same |tablet_metadata| share one lookup of the current schema. A
    // Rowset that can decode a seek range (it or its tablet has a range, and it is not a primary-key rowset with a
    // separate sort key) keeps it, or makes a holder of its own when it is nullptr; any other Rowset keeps none.
    //
    // Requires:
    //  - |tablet_mgr| and |tablet_metadata| is not nullptr
    //  - 0 <= |rowset_index| && |rowset_index| < tablet_metadata->rowsets_size()
    //  - |tablet_schema|, when not nullptr, is built from the schema this rowset maps to in |tablet_metadata|
    //  - |current_tablet_schema|, when not nullptr, holds this same |tablet_metadata|
    explicit Rowset(TabletManager* tablet_mgr, TabletMetadataPtr tablet_metadata, int rowset_index,
                    size_t compaction_segment_limit, TabletSchemaPtr tablet_schema = nullptr,
                    std::shared_ptr<CurrentTabletSchemaHolder> current_tablet_schema = nullptr);

    // Create a Rowset with a specific segment range [segment_start, segment_end).
    // Used for large rowset split compaction where a single rowset is split into multiple subtasks.
    // Each subtask processes a subset of segments.
    //
    // Requires:
    //  - segment_start >= 0
    //  - segment_end > segment_start
    //  - segment_end <= metadata.segments_size()
    explicit Rowset(TabletManager* tablet_mgr, TabletMetadataPtr tablet_metadata, int rowset_index,
                    int32_t segment_start, int32_t segment_end);

    ~Rowset() override;

    DISALLOW_COPY_AND_MOVE(Rowset);

    StatusOr<std::vector<ChunkIteratorPtr>> read(const Schema& schema, const RowsetReadOptions& options);
    StatusOr<std::vector<ChunkIteratorPtr>> read(const Schema& schema, const RowsetReadOptions& options,
                                                 const std::vector<SegmentPtr>& prepared_segments);
    StatusOr<std::vector<ChunkIteratorPtr>> read_prepared_segment(
            const Schema& schema, const RowsetReadOptions& options, const std::vector<SegmentPtr>& prepared_segments,
            size_t segment_idx, const PreparedSegmentReadStatePtr& prepared_segment_state,
            std::vector<ChunkIteratorPtr>* reusable_segment_iterators = nullptr);
    // Default to archived ordinals. A grouped reader may request its current ID space
    // after validating that both schemas retain the same ordered sort-key UIDs.
    StatusOr<std::optional<SeekRange>> get_seek_range(const TabletSchemaCSPtr& decoding_schema = nullptr) const;
    Status init_segment_read_options(const RowsetReadOptions& options, const LakeIOOptions& lake_io_opts,
                                     const DisjunctivePredicates& delete_predicates, OlapReaderStatistics* stats,
                                     SegmentReadOptions* segment_options) const;
    Status set_segment_tablet_range(size_t segment_idx, const std::optional<SeekRange>& shared_segment_range,
                                    SegmentReadOptions* segment_options) const;
    Schema build_segment_schema(const Schema& schema, const RowsetReadOptions& options,
                                const DisjunctivePredicates& delete_predicates) const;

    StatusOr<size_t> get_read_iterator_num();

    // only used for updatable tablets' rowset, for update state load, it wouldn't load delvec
    // simply get iterators to iterate all rows without complex options like predicates
    // |schema| read schema
    // |stats| used for iterator read stats
    // |chunk_size| rows per chunk, 0 keeps the SegmentReadOptions default
    // return iterator list, an iterator for each segment,
    // if the segment is empty, it wouln't add this iterator to iterator list
    // this function does not expect segment schema will be changed, so return error if record predicate exists
    // but does not match its chunk schema
    StatusOr<std::vector<ChunkIteratorPtr>> get_each_segment_iterator(const Schema& schema, bool file_data_cache,
                                                                      OlapReaderStatistics* stats,
                                                                      size_t chunk_size = 0);

    // Like get_each_segment_iterator() -- same positional result, same tablet range, zero-row segments as
    // empty iterators, lost segments as null -- but every segment is opened afresh with |segment_schema|
    // instead of coming from the metacache with the rowset's tablet schema. For reading a column the
    // tablet schema does not have, such as the hidden per-row column-set id "__cset__" of a flexible
    // partial update (reserved unique id), which a Segment opened with the tablet schema has no reader for.
    StatusOr<std::vector<ChunkIteratorPtr>> get_each_segment_iterator_with_schema(
            const Schema& schema, const TabletSchemaCSPtr& segment_schema, bool file_data_cache,
            OlapReaderStatistics* stats);

    // The |index|-th slot of get_each_segment_iterator_with_schema(), opening only that segment.
    StatusOr<ChunkIteratorPtr> get_segment_iterator_with_schema(int index, const Schema& schema,
                                                                const TabletSchemaCSPtr& segment_schema,
                                                                bool file_data_cache, OlapReaderStatistics* stats);

    // Flexible partial update: the per-row column-set ids stored in the hidden "__cset__" column of segment
    // |index|, in the row order of get_each_segment_iterator(). Empty when no row of the segment belongs
    // to this tablet.
    StatusOr<std::vector<int16_t>> read_column_set_ids(int index);

    // used for primary index load, it will get segment iterator by specifice version and it's delvec,
    // without complex options like predicates
    // |schema| read schema
    // |version| read version, use for get delvec
    // |stats| used for iterator read stats
    // return iterator list, an iterator for each segment,
    // if the segment is empty, it wouln't add this iterator to iterator list
    // this function does not expect segment schema will be changed, so return error if record predicate exists
    // but does not match its chunk schema
    // |rowid_range_per_segment|: if non-null, rowid_range_per_segment[i] specifies the row range
    // to scan for the i-th segment. If the pointer at index i is null, the entire segment is scanned.
    // The vector size must equal num_segments() if provided.
    // |per_segment_stats|: if non-null, the i-th segment iterator is created with per_segment_stats[i]
    // as its OlapReaderStatistics, so callers that later scan different segments concurrently do not
    // race on one shared stats object; else all segments share |stats|. Size must equal the segment
    // count if provided.
    // |delvec_metadata|: if non-null, this tablet's metadata at |version|, which the delete vectors are
    // read from. A caller that builds iterators over many rowsets resolves it once and passes it to each,
    // so that no segment reads |version|'s metadata back from storage on its own.
    StatusOr<std::vector<ChunkIteratorPtr>> get_each_segment_iterator_with_delvec(
            const Schema& schema, int64_t version, const MetaFileBuilder* builder, OlapReaderStatistics* stats,
            const std::vector<SparseRangePtr>* rowid_range_per_segment = nullptr,
            const std::vector<OlapReaderStatistics*>* per_segment_stats = nullptr,
            const TabletMetadataPtr& delvec_metadata = nullptr);

    [[nodiscard]] bool is_overlapped() const override { return metadata().overlapped(); }

    // if _compaction_segment_limit is set > 0, it means only partial segments will be used
    // if _segment_range_end > 0, it means segment range mode is used
    [[nodiscard]] int64_t num_segments() const {
        if (_segment_range_end > 0) {
            return _segment_range_end - _segment_range_start;
        }
        return _compaction_segment_limit > 0 ? _compaction_segment_limit : metadata().segment_metas_size();
    }

    // only used in compaction
    [[nodiscard]] bool partial_segments_compaction() const { return _compaction_segment_limit > 0; }

    // Check if this rowset uses segment range mode (for large rowset split compaction)
    [[nodiscard]] bool is_segment_range_mode() const { return _segment_range_end > 0; }

    // Whether LakeIOOptions::hold_segments can be honoured for this rowset. Holding only pays off
    // when read() can feed the held set through the prepared-segments path, and that path indexes
    // segments by metadata position: partial-compaction trims the head of the loaded vector and
    // segment-range mode starts it at _segment_range_start, so neither can be indexed that way.
    // Those rowsets keep the original load-per-read path (and therefore the metadata cache).
    [[nodiscard]] bool can_hold_segments() const { return !partial_segments_compaction() && !is_segment_range_mode(); }

    // Drop the held input segments and the task-scoped delvec store, so a compaction task that
    // decided its input set does not fit the per-worker memory budget stops pinning them (see
    // CompactionTask::chunk_size_with_held_segments). Callers already holding a set returned by
    // segments() keep their own references, so this is safe while a read is in flight.
    void release_held_segments();

    // Refresh the resident segment size and its gauge before sizing a column group. This includes
    // lazily loaded indexes and any segments kept by the JSON memo after holding is disabled.
    int64_t held_segments_bytes() const;

    // Shared by every range-split subtask; once disabled, neither segments nor delvecs may be held again.
    bool hold_disabled() const {
        std::lock_guard<std::mutex> l(_held_segments_mutex);
        return _hold_disabled;
    }

    // Get segment range [start, end), only valid when is_segment_range_mode() returns true
    [[nodiscard]] int32_t segment_range_start() const { return _segment_range_start; }
    [[nodiscard]] int32_t segment_range_end() const { return _segment_range_end; }
    // only used in compaction
    [[nodiscard]] Status add_partial_compaction_segments_info(TxnLogPB_OpCompaction* op_compaction,
                                                              TabletWriter* writer, uint64_t& uncompacted_num_rows,
                                                              uint64_t& uncompacted_data_size);

    [[nodiscard]] int64_t num_rows() const override { return metadata().num_rows(); }

    [[nodiscard]] int64_t num_dels() const { return metadata().num_dels(); }

    [[nodiscard]] int64_t data_size() const { return metadata().data_size(); }

    [[nodiscard]] int64_t data_size_after_deletion() const;

    [[nodiscard]] uint32_t id() const { return metadata().id(); }

    [[nodiscard]] RowsetId rowset_id() const override;

    [[nodiscard]] int index() const { return _index; }

    [[nodiscard]] const RowsetMetadataPB& metadata() const { return *_metadata; }

    [[nodiscard]] std::vector<SegmentSharedPtr> get_segments() override;
    [[nodiscard]] StatusOr<std::vector<SegmentSharedPtr>> get_segments_checked() override;
    [[nodiscard]] StatusOr<std::vector<SegmentSharedPtr>> get_segments_checked(const LakeIOOptions& lake_io_opts,
                                                                               OlapReaderStatistics* stats,
                                                                               const std::atomic<bool>* is_cancelled);
    // Before a CLASSIC physical split plans its splits, hands it the segment set the tablet preparation already
    // opened, in metadata order, so that the splitter and the split readers use the same Segment objects. The
    // query's split contexts own these rowsets and their segment references.
    Status set_segments_for_split(const std::vector<SegmentPtr>& segments);

    StatusOr<std::vector<SegmentPtr>> segments(bool fill_cache);

    // If |stats| is not null, the segment footers this call reads are added to it. If |is_cancelled| is
    // not null, loading stops with Status::Cancelled once it is set.
    [[nodiscard]] StatusOr<std::vector<SegmentPtr>> segments(const LakeIOOptions& lake_io_opts,
                                                             OlapReaderStatistics* stats = nullptr,
                                                             const std::atomic<bool>* is_cancelled = nullptr);

    // Pairs a loaded segment with its position in _metadata->segment_metas(). load_segments() does not
    // keep its result index-aligned with segment_metas -- segment-range start and partial-compaction
    // trim shift/drop entries -- so an element's index there is NOT its metadata position; consult
    // per-segment metadata (e.g. shared()) via `segment_meta_pos`, the segment_metas() array position,
    // not Segment::id()/segment_idx. A lost segment (experimental_lake_ignore_lost_segment) is the
    // exception: it is kept in place as a nullptr placeholder to preserve alignment. As a result the
    // `segment` here -- and the SegmentPtr entries from segments()/get_segments() -- can be null, so
    // every consumer must treat a null segment as "skip this one".
    struct LoadedSegment {
        SegmentPtr segment;           // nullptr if the segment was skipped, filtered out, or lost
        int32_t segment_meta_pos = 0; // position in _metadata->segment_metas()
    };

    // Loads the segment at |segment_meta_pos| of segment_metas() the way load_segments() does, for a caller that
    // loads the segments of several rowsets at once. Only for a rowset that can_hold_segments(), whose segments are
    // exactly segment_metas() in order. Returns nullptr for a lost segment that experimental_lake_ignore_lost_segment
    // skips. If |stats| is not null, the footer read is added to it.
    StatusOr<SegmentPtr> load_segment_at(int32_t segment_meta_pos, const LakeIOOptions& lake_io_opts,
                                         OlapReaderStatistics* stats);

    // Non-blocking metadata cache lookup for the same position and key as load_segment_at(). Returns nullptr for a
    // miss, an entry whose open has not finished, an entry opened with another schema, or a rowset whose segments are
    // not exactly segment_metas() in order.
    SegmentPtr lookup_opened_segment_at(int32_t segment_meta_pos, const LakeIOOptions& lake_io_opts) const;

    // `fill_cache` controls `fill_data_cache` and `fill_meta_cache`
    Status load_segments(std::vector<SegmentPtr>* segments, bool fill_cache, int64_t buffer_size = -1);
    Status load_segments(std::vector<LoadedSegment>* segments, bool fill_cache, int64_t buffer_size = -1);

    // |open_stats|, if not null, receives the segment footer reads. It is separate from seg_options.stats, which
    // belongs to the iterators later built on these segments. Returns Status::Cancelled without loading the
    // remaining segments once seg_options.is_cancelled is set.
    [[nodiscard]] Status load_segments(
            std::vector<LoadedSegment>* segments, SegmentReadOptions& seg_options,
            std::pair<std::vector<LoadedSegment>, std::vector<LoadedSegment>>* not_used_segments,
            const std::unordered_set<int>* skip_segment_idxs = nullptr, OlapReaderStatistics* open_stats = nullptr);

    int64_t tablet_id() const { return _tablet_id; }

    [[nodiscard]] int64_t version() const { return metadata().version(); }

    TabletSchemaPtr tablet_schema() const { return _tablet_schema; }

    bool has_data_files() const override { return num_segments() > 0 || num_dels() > 0; }

    // no practical significance, just compatible interface
    int64_t start_version() const override { return 0; }
    int64_t end_version() const override { return 0; }

private:
    FileInfo segment_file_info(int32_t segment_meta_pos, const LakeIOOptions& lake_io_opts,
                               std::shared_ptr<FileSystem> fs) const;
    struct ReadContext {
        const std::vector<SegmentPtr>* prepared_segments = nullptr;
        std::optional<size_t> target_segment_idx = std::nullopt;
        const PreparedSegmentReadState* prepared_segment_state = nullptr;
        std::vector<ChunkIteratorPtr>* reusable_segment_iterators = nullptr;
    };

    StatusOr<std::vector<ChunkIteratorPtr>> do_read(const Schema& schema, const RowsetReadOptions& options,
                                                    const ReadContext& context);

    // Requires _held_segments_mutex. Updates the gauge by the difference from its last sample.
    int64_t refresh_held_segments_bytes_locked() const;

    TabletManager* _tablet_mgr;
    int64_t _tablet_id;
    const RowsetMetadataPB* _metadata;
    int _index;
    TabletSchemaPtr _tablet_schema;
    TabletMetadataPtr _tablet_metadata;
    // The current schema of _tablet_metadata, for get_seek_range(). Only a Rowset that can decode a seek range has one
    // (see the constructor): shared by the Rowsets of one get_rowsets() call, its own when built otherwise. nullptr
    // for any other Rowset and for one built without tablet metadata.
    std::shared_ptr<CurrentTabletSchemaHolder> _current_tablet_schema;
    std::vector<SegmentSharedPtr> _segments;
    // Set once get_segments_checked() materializes _segments. Keyed on an explicit flag (not
    // _segments.empty()) so a zero-segment rowset loads once, and stays false on a transient
    // failure so a retry re-attempts it (issue #75203).
    bool _segments_loaded = false;
    bool _parallel_load;
    // only takes effect when rowset is overlapped, tells how many segments will be used in compaction,
    // default is 0 means every segment will be used.
    // only used for compaction
    size_t _compaction_segment_limit;
    // Guards _held_segments: the column-group pass loop is single-threaded, but range-split
    // parallel compaction may share one Rowset instance across subtasks.
    mutable std::mutex _held_segments_mutex;
    // Segments held by segments() when LakeIOOptions::hold_segments is set; lives as long as this
    // Rowset instance, which for compaction is the whole task.
    std::vector<SegmentPtr> _held_segments;
    // Last sampled resident size, also this Rowset's contribution to the gauge. Refreshed as later
    // column groups load indexes; the destructor removes this same contribution.
    mutable int64_t _held_segments_bytes = 0;
    // Single-flight election for the held-segment load: true while one caller is loading outside
    // the lock. Range-split subtasks that miss together must not each load the full input set;
    // waiters block on _held_segments_cv, and a failed (or unheld) load clears the flag before
    // notifying so a waiter takes over and retry semantics survive.
    bool _held_segments_loading = false;
    std::condition_variable _held_segments_cv;
    // Sticky: once a task gives up holding for this rowset, no caller may start holding it again.
    // See hold_disabled().
    bool _hold_disabled = false;
    // Delvec store shared by every pass's delvec loader, same lifetime and guard rules as
    // _held_segments; created lazily on the primary-key compaction read path.
    // mutable: lazily created inside const init_segment_read_options.
    mutable std::shared_ptr<CompactionDelvecHolder> _held_delvecs;
    // Segment range for large rowset split compaction.
    // When _segment_range_end > 0, only segments in [_segment_range_start, _segment_range_end) are used.
    // Default is 0, meaning all segments are used.
    int32_t _segment_range_start = 0;
    int32_t _segment_range_end = 0;
};

} // namespace starrocks::lake
