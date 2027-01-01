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

#include <optional>
#include <unordered_map>

#include "compute_env/query/scan_conjuncts_manager.h"
#include "connector_primitive/connector.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/conjunctive_predicates.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"

namespace starrocks {
class ThreadPool;
class TabletSchema;
class TabletMetadataPB;
class SlotDescriptor;
namespace lake {
class TabletManager;
}
namespace pipeline {
struct LakeSplitContext;
}
} // namespace starrocks

namespace starrocks::connector {

// Check if all PK columns are in the selected slots. Used by CACHE SELECT to
// decide whether to warm up persistent index SST files.
bool has_all_pk_columns_selected(const TabletSchema* tablet_schema, const std::vector<SlotDescriptor*>& slots);

// Warm up persistent index SST files for cloud-native PK tables.
Status warmup_pk_index_sst_files(const TabletMetadataPB* metadata, lake::TabletManager* tablet_mgr);

class LakeConnector final : public Connector {
public:
    ~LakeConnector() override = default;

    DataSourceProviderPtr create_data_source_provider(ConnectorScanNode* scan_node,
                                                      const TPlanNode& plan_node) const override;

    ConnectorType connector_type() const override { return ConnectorType::LAKE; }
};

class LakeDataSourceProvider;

class LakeDataSource final : public DataSource {
public:
    explicit LakeDataSource(const LakeDataSourceProvider* provider, const TScanRange& scan_range);
    ~LakeDataSource() override;

    std::string name() const override;
    Status open(RuntimeState* state) override;
    void close(RuntimeState* state) override;
    Status get_next(RuntimeState* state, ChunkPtr* chunk) override;
    bool has_reusable_state() const override;
    bool can_reuse_with(pipeline::ScanMorsel& morsel) const override;
    Status reuse(RuntimeState* state, pipeline::ScanMorsel* morsel) override;
    void release_for_reuse(RuntimeState* state) override;

    int64_t raw_rows_read() const override { return _raw_rows_read; }
    int64_t num_rows_read() const override { return _num_rows_read; }
    int64_t num_bytes_read() const override { return _bytes_read; }
    ScanAuditCounters scan_audit_counters() const override { return _scan_audit_counters; }
    int64_t cpu_time_spent() const override { return _cpu_time_spent_ns; }

    void get_split_tasks(std::vector<pipeline::ScanSplitContextPtr>* split_tasks) override {
        if (_reader != nullptr) {
            _reader->get_split_tasks(split_tasks);
        }
    }

    // parse_runtime_filters is used to generate min-max predicates from runtime filters, while LakeDataSource already
    // generates predicates by ScanConjunctsManager, so skip parse_runtime_filters to make the parse logic is consistent
    // to the share-nothing mode.
    Status parse_runtime_filters(RuntimeState* state) override { return Status::OK(); }

    TabletSchemaCSPtr TEST_tablet_schema() const { return _tablet_schema; }
    const TabletReaderParams& TEST_params() const { return _params; }

private:
    struct ReusableReaderKey {
        lake::PreparedTabletReadStatePtr prepared_tablet_read_state;
    };
    struct RuntimeFilterSnapshot {
        bool has_descriptor = false;
        bool stream_build = false;
        bool arrived = false;
        size_t version = 0;
    };
    using RuntimeFilterSnapshots = std::unordered_map<int32_t, RuntimeFilterSnapshot>;

    Status get_tablet(const TInternalScanRange& scan_range);
    Status init_global_dicts(TabletReaderParams* params);
    Status init_unused_output_columns(const std::vector<std::string>& unused_output_columns);
    Status init_scanner_columns(std::vector<uint32_t>& scanner_columns, std::vector<uint32_t>& reader_columns);
    void decide_chunk_size(bool has_predicate);
    Status init_reader_params(const std::vector<OlapScanRange*>& key_ranges);
    Status init_tablet_reader(RuntimeState* state, bool use_prepared_state = true);
    Status reopen_reader(RuntimeState* state);
    void apply_child_split_context(const pipeline::LakeSplitContext& split_context, bool use_prepared_state);
    Status build_scan_range(RuntimeState* state);
    void init_counter(RuntimeState* state);
    void _update_scan_audit_counters(int64_t raw_rows_read, int64_t rows_del_filtered_after_read, int64_t remote_bytes,
                                     int64_t local_disk_bytes);
    void update_realtime_counter(Chunk* chunk);
    void update_counter(RuntimeState* state);
    void _init_vector_index_counters();
    void _init_gin_counters();
    void _init_prepared_split_counters();
    void _init_seed_vector_index_counters();
    void _init_tablet_prepare_counters();
    void _update_vector_index_counters(const OlapReaderStatistics& reader_stats);
    void _update_prepared_split_counters(const OlapReaderStatistics& reader_stats);
    void _update_seed_vector_index_counters(const OlapReaderStatistics& reader_stats);
    void _update_tablet_prepare_counters(const OlapReaderStatistics& reader_stats);
    void _update_gin_counters(const OlapReaderStatistics& reader_stats);
    void refresh_reusable_reader_key();
    const pipeline::LakeSplitContext* reusable_child_context(pipeline::ScanMorsel& morsel) const;
    Status rebuild_scan_conjuncts(RuntimeState* state);
    void reset_reader_before_runtime_filter_reinit(RuntimeState* state);
    Status reinit_reader_with_late_runtime_filters(RuntimeState* state,
                                                   RuntimeFilterSnapshots runtime_filter_snapshots);
    RuntimeFilterSnapshots capture_runtime_filter_snapshots() const;
    void remember_runtime_filter_snapshots(RuntimeFilterSnapshots snapshots);
    bool needs_late_runtime_filter_reinit(const RuntimeFilterSnapshots& current_snapshots) const;

    Status _extend_schema_by_access_paths();
    void _inherit_default_value_from_json(TabletColumn* column, const TabletColumn& root_column,
                                          const ColumnAccessPath* path);
    Status init_column_access_paths(Schema* schema);
    Status prune_schema_by_access_paths(Schema* schema);

private:
    const LakeDataSourceProvider* _provider;
    const TInternalScanRange _scan_range;
    const std::optional<TGroupedRangeTask> _wire_grouped_range_task;
    bool _range_clip_task_counted = false;
    Status _scan_range_status = Status::OK();

    Status _status = Status::OK();
    // The conjuncts couldn't push down to storage engine
    std::vector<ExprContext*> _not_push_down_conjuncts;
    PredicateTree _non_pushdown_pred_tree;
    Filter _selection;

    ObjectPool _obj_pool;

    RuntimeState* _runtime_state = nullptr;
    const std::vector<SlotDescriptor*>* _slots = nullptr;
    std::vector<std::unique_ptr<OlapScanRange>> _key_ranges;
    std::vector<OlapScanRange*> _scanner_ranges;
    std::unique_ptr<ScanConjunctsManager> _conjuncts_manager = nullptr;

    lake::VersionedTablet _tablet;
    TabletSchemaCSPtr _tablet_schema;
    TabletReaderParams _params{};
    std::shared_ptr<lake::TabletReader> _reader;
    // projection iterator, doing the job of choosing |_scanner_columns| from |_reader_columns|.
    std::shared_ptr<ChunkIterator> _prj_iter;
    bool _needs_reopen = false;
    ReusableReaderKey _reusable_reader_key;
    RuntimeFilterSnapshots _observed_runtime_filter_snapshots;

    std::unordered_set<uint32_t> _unused_output_column_ids;
    // For release memory.
    using PredicatePtr = std::unique_ptr<ColumnPredicate>;
    std::vector<PredicatePtr> _predicate_free_pool;

    // slot descriptors for each one of |output_columns|.
    std::vector<SlotDescriptor*> _query_slots;

    std::vector<ColumnAccessPathPtr> _column_access_paths;

    // Vector index search
    bool _use_vector_index = false;
    bool _refine_distance = false;
    std::string _vector_distance_column_name;
    SlotId _vector_slot_id = 0;

    // The following are profile measures
    int64_t _num_rows_read = 0;
    int64_t _raw_rows_read = 0;
    int64_t _bytes_read = 0;
    ScanAuditCounters _scan_audit_counters;
    int64_t _cpu_time_spent_ns = 0;

    RuntimeProfile::Counter* _bytes_read_counter = nullptr;
    RuntimeProfile::Counter* _rows_read_counter = nullptr;

    RuntimeProfile::Counter* _expr_filter_timer = nullptr;
    RuntimeProfile::Counter* _expr_filter_counter = nullptr;
    RuntimeProfile::Counter* _create_seg_iter_timer = nullptr;
    // Segment-level zone map prune. Runs during iterator creation, so it is a child of
    // CreateSegmentIter, not of SegmentInit.
    RuntimeProfile::Counter* _segment_zone_map_filter_timer = nullptr;
    RuntimeProfile::Counter* _io_timer = nullptr;
    RuntimeProfile::Counter* _read_compressed_counter = nullptr;
    RuntimeProfile::Counter* _decompress_timer = nullptr;
    RuntimeProfile::Counter* _page_decode_timer = nullptr;
    RuntimeProfile::Counter* _read_uncompressed_counter = nullptr;
    RuntimeProfile::Counter* _raw_rows_counter = nullptr;
    RuntimeProfile::Counter* _pred_filter_counter = nullptr;
    RuntimeProfile::Counter* _del_vec_filter_counter = nullptr;
    RuntimeProfile::Counter* _pred_filter_timer = nullptr;
    RuntimeProfile::Counter* _rf_pred_filter_timer = nullptr;
    RuntimeProfile::Counter* _rf_pred_input_rows = nullptr;
    RuntimeProfile::Counter* _rf_pred_output_rows = nullptr;
    RuntimeProfile::Counter* _chunk_copy_timer = nullptr;
    RuntimeProfile::Counter* _get_delvec_timer = nullptr;
    RuntimeProfile::Counter* _get_delta_column_group_timer = nullptr;
    RuntimeProfile::Counter* _seg_init_timer = nullptr;
    RuntimeProfile::Counter* _column_iterator_init_timer = nullptr;
    RuntimeProfile::Counter* _bitmap_index_iterator_init_timer = nullptr;
    // Remaining SegmentInit phases. Reported unconditionally, like every other SegmentInit child: a
    // display threshold would drop a phase below it, and the point of these counters is that
    // SegmentInit minus the sum of its children is a residual you can compute rather than guess at.
    RuntimeProfile::Counter* _segment_init_prepare_timer = nullptr;
    RuntimeProfile::Counter* _rowid_range_filter_timer = nullptr;
    RuntimeProfile::Counter* _precomputed_range_filter_timer = nullptr;
    RuntimeProfile::Counter* _tablet_range_filter_timer = nullptr;
    RuntimeProfile::Counter* _del_vector_apply_timer = nullptr;
    RuntimeProfile::Counter* _segment_init_finalize_timer = nullptr;
    RuntimeProfile::Counter* _rewrite_predicates_timer = nullptr;
    RuntimeProfile::Counter* _init_context_timer = nullptr;
    RuntimeProfile::Counter* _zone_map_filter_timer = nullptr;
    RuntimeProfile::Counter* _rows_key_range_filter_timer = nullptr;
    RuntimeProfile::Counter* _rows_key_range_counter = nullptr;
    RuntimeProfile::Counter* _bf_filter_timer = nullptr;
    RuntimeProfile::Counter* _zm_filtered_counter = nullptr;
    RuntimeProfile::Counter* _bf_filtered_counter = nullptr;
    RuntimeProfile::Counter* _seg_zm_filtered_counter = nullptr;
    RuntimeProfile::Counter* _seg_metadata_filtered_counter = nullptr;
    RuntimeProfile::Counter* _segs_metadata_filtered_counter = nullptr;
    RuntimeProfile::Counter* _seg_rt_filtered_counter = nullptr;
    RuntimeProfile::Counter* _sk_filtered_counter = nullptr;
    RuntimeProfile::Counter* _rows_after_sk_filtered_counter = nullptr;
    RuntimeProfile::Counter* _block_seek_timer = nullptr;
    RuntimeProfile::Counter* _block_seek_counter = nullptr;
    RuntimeProfile::Counter* _block_load_timer = nullptr;
    RuntimeProfile::Counter* _block_load_counter = nullptr;
    RuntimeProfile::Counter* _block_fetch_timer = nullptr;
    RuntimeProfile::Counter* _bi_filtered_counter = nullptr;
    RuntimeProfile::Counter* _bi_filter_timer = nullptr;
    RuntimeProfile::Counter* _bi_prefetch_pages_counter = nullptr;
    RuntimeProfile::Counter* _bi_prefetch_blocks_counter = nullptr;
    RuntimeProfile::Counter* _vector_index_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_load_timer = nullptr;
    RuntimeProfile::Counter* _get_row_ranges_by_vector_index_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_cache_lookup_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_file_open_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_read_file_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_init_index_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_searcher_init_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_cache_hit_counter = nullptr;
    RuntimeProfile::Counter* _vector_index_cache_miss_counter = nullptr;
    RuntimeProfile::Counter* _vector_search_timer = nullptr;
    RuntimeProfile::Counter* _process_vector_distance_and_id_timer = nullptr;
    RuntimeProfile::Counter* _vector_index_filtered_counter = nullptr;

    // Gin filter Statistics
    RuntimeProfile::Counter* _gin_filtered_timer = nullptr;
    RuntimeProfile::Counter* _gin_filtered_counter = nullptr;
    RuntimeProfile::Counter* _gin_prefix_filter_timer = nullptr;
    RuntimeProfile::Counter* _gin_ngram_dict_filter_timer = nullptr;
    RuntimeProfile::Counter* _gin_predicate_dict_filter_timer = nullptr;
    RuntimeProfile::Counter* _gin_dict_counter = nullptr;
    RuntimeProfile::Counter* _gin_ngram_dict_counter = nullptr;
    RuntimeProfile::Counter* _gin_ngram_dict_filtered_counter = nullptr;
    RuntimeProfile::Counter* _gin_predicate_dict_filtered_counter = nullptr;

    RuntimeProfile::Counter* _pushdown_predicates_counter = nullptr;
    RuntimeProfile::Counter* _non_pushdown_predicates_counter = nullptr;
    RuntimeProfile::Counter* _rowsets_read_count = nullptr;
    RuntimeProfile::Counter* _segments_read_count = nullptr;
    RuntimeProfile::Counter* _phy_rowsets_count = nullptr;
    RuntimeProfile::Counter* _phy_segments_count = nullptr;
    RuntimeProfile::Counter* _total_columns_data_page_count = nullptr;
    RuntimeProfile::Counter* _read_pk_index_timer = nullptr;
    RuntimeProfile::Counter* _lake_prepared_rowsets_counter = nullptr;
    RuntimeProfile::Counter* _lake_prepared_segments_counter = nullptr;
    RuntimeProfile::Counter* _lake_prepared_scan_rows_counter = nullptr;
    RuntimeProfile::Counter* _lake_prepared_scan_ranges_counter = nullptr;
    RuntimeProfile::Counter* _lake_prerefinement_coarse_counter = nullptr;
    RuntimeProfile::Counter* _lake_reusable_segment_iter_created_counter = nullptr;
    RuntimeProfile::Counter* _lake_reusable_segment_iter_reused_counter = nullptr;
    RuntimeProfile::Counter* _lake_late_rf_reinit_counter = nullptr;
    RuntimeProfile::Counter* _lake_prepared_seed_timer = nullptr;
    RuntimeProfile::Counter* _lake_prepared_tablet_timer = nullptr;
    // TabletPrepareTime breakdown (children of TabletPrepareTime): opening the segments and loading their
    // short key indexes.
    RuntimeProfile::Counter* _lake_tablet_prepare_segment_open_timer = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_segments_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_segments_opened_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_io_timer = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_io_count_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_io_remote_timer = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_io_count_remote_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_bytes_read_remote_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_cached_segments_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_warm_index_segments_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_warm_index_ranges_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_warm_index_blocks_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_warm_index_skipped_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_warm_index_pruned_segments_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_warm_index_zone_map_pruned_segments_counter = nullptr;
    RuntimeProfile::Counter* _lake_tablet_prepare_inline_rowsets_counter = nullptr;
    RuntimeProfile::Counter* _lake_initial_coarse_counter = nullptr;
    RuntimeProfile::Counter* _lake_refined_counter = nullptr;
    // SeedPrepareTime breakdown (children of SeedPrepareTime): the seed's one-time per-segment prune cost.
    RuntimeProfile::Counter* _lake_seed_io_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_io_count_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_io_remote_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_io_count_remote_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_bytes_read_remote_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_segment_init_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_load_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_get_row_ranges_by_vector_index_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_cache_lookup_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_file_open_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_read_file_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_init_index_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_searcher_init_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_cache_hit_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_cache_miss_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_search_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_process_vector_distance_and_id_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_vector_index_filtered_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_zonemap_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_zonemap_filtered_counter = nullptr;
    RuntimeProfile::Counter* _lake_seed_bf_timer = nullptr;
    RuntimeProfile::Counter* _lake_seed_bf_filtered_counter = nullptr;
    // Per-source prepared-split morsel counts this scan consumed; emitted per morsel, reset on reuse.
    // MorselsCount (scan-operator level) == initial-coarse + pre-refinement-coarse + refined in the prepared path.
    int64_t _lake_prerefinement_coarse_splits = 0;
    int64_t _lake_initial_coarse_splits = 0;
    int64_t _lake_refined_splits = 0;

    // Page count
    RuntimeProfile::Counter* _pages_count_memory_counter = nullptr;
    RuntimeProfile::Counter* _pages_count_local_disk_counter = nullptr;
    RuntimeProfile::Counter* _pages_count_remote_counter = nullptr;
    RuntimeProfile::Counter* _pages_count_total_counter = nullptr;
    // Compressed bytes read
    RuntimeProfile::Counter* _compressed_bytes_read_local_disk_counter = nullptr;
    RuntimeProfile::Counter* _compressed_bytes_read_remote_counter = nullptr;
    RuntimeProfile::Counter* _compressed_bytes_read_total_counter = nullptr;
    RuntimeProfile::Counter* _compressed_bytes_read_request_counter = nullptr;
    // IO count
    RuntimeProfile::Counter* _io_count_local_disk_counter = nullptr;
    RuntimeProfile::Counter* _io_count_remote_counter = nullptr;
    RuntimeProfile::Counter* _io_count_total_counter = nullptr;
    RuntimeProfile::Counter* _io_count_request_counter = nullptr;
    // IO time
    RuntimeProfile::Counter* _io_ns_local_disk_timer = nullptr;
    RuntimeProfile::Counter* _io_ns_remote_timer = nullptr;
    RuntimeProfile::Counter* _io_ns_total_timer = nullptr;
    // Prefetch
    RuntimeProfile::Counter* _prefetch_hit_counter = nullptr;
    RuntimeProfile::Counter* _prefetch_wait_finish_timer = nullptr;
    RuntimeProfile::Counter* _prefetch_pending_timer = nullptr;
    RuntimeProfile::Counter* _remote_io_queue_wait_timer = nullptr;
    RuntimeProfile::Counter* _remote_io_fill_wait_timer = nullptr;
    RuntimeProfile::Counter* _remote_io_fill_join_counter = nullptr;
    RuntimeProfile::Counter* _segment_first_chunk_counter = nullptr;
    RuntimeProfile::Counter* _segment_read_ahead_counter = nullptr;
    RuntimeProfile::Counter* _segment_first_chunk_timer = nullptr;
    RuntimeProfile::Counter* _remote_prefetch_block_counter = nullptr;
    RuntimeProfile::Counter* _remote_prefetch_rejected_block_counter = nullptr;
    RuntimeProfile::Counter* _remote_prefetch_range_counter = nullptr;
    RuntimeProfile::Counter* _remote_prefetch_cached_page_counter = nullptr;
    RuntimeProfile::Counter* _remote_prefetch_idle_window_counter = nullptr;
    RuntimeProfile::Counter* _remote_prefetch_late_read_ahead_counter = nullptr;

    RuntimeProfile::Counter* _pushdown_access_paths_counter = nullptr;
};

// ================================

class LakeDataSourceProvider final : public DataSourceProvider {
public:
    friend class LakeDataSource;
    explicit LakeDataSourceProvider(const TPlanNode& plan_node);
    ~LakeDataSourceProvider() override;

    DataSourcePtr create_data_source(const TScanRange& scan_range) override;

    Status init(ObjectPool* pool, RuntimeState* state) override;
    const TupleDescriptor* tuple_descriptor(RuntimeState* state) const override;

    bool always_shared_scan() const override { return false; }
    bool is_grouped_scan() const { return _is_grouped_scan; }

    StatusOr<pipeline::MorselQueueBuilderPtr> convert_scan_range_to_morsel_queue_builder(
            const std::vector<TScanRangeParams>& scan_ranges, int node_id, int32_t pipeline_dop,
            bool enable_tablet_internal_parallel, TTabletInternalParallelMode::type tablet_internal_parallel_mode,
            size_t num_total_scan_ranges, size_t scan_parallelism = 0) override;

    // When every driver has scan ranges of its own, the split decision runs once per driver, one driver after another,
    // and each reads the metadata of only its own few tablets. Read the row counts of all the drivers' tablets here
    // instead, in parallel as _get_tablet_num_rows() does, and keep them for those decisions.
    void prepare_morsel_queues(const std::vector<TScanRangeParams>& scan_ranges,
                               const std::map<int32_t, std::vector<TScanRangeParams>>& scan_ranges_per_driver_seq,
                               bool enable_tablet_internal_parallel) override;

    // for ut
    void set_lake_tablet_manager(lake::TabletManager* tablet_manager) { _tablet_manager = tablet_manager; }
    lake::TabletManager* tablet_manager() const { return _tablet_manager; }
    void set_metadata_load_pool(ThreadPool* pool) { _metadata_load_pool = pool; }

    // possiable physical distribution optimize of data source
    bool sorted_by_keys_per_tablet() const override {
        return _t_lake_scan_node.__isset.sorted_by_keys_per_tablet && _t_lake_scan_node.sorted_by_keys_per_tablet;
    }
    bool output_chunk_by_bucket() const override {
        return _t_lake_scan_node.__isset.output_chunk_by_bucket && _t_lake_scan_node.output_chunk_by_bucket;
    }

    size_t next_uniq_id() const { return starrocks::next_uniq_id(_t_lake_scan_node); }

    bool is_asc_hint() const override {
        if (!sorted_by_keys_per_tablet() && _t_lake_scan_node.__isset.output_asc_hint) {
            return _t_lake_scan_node.output_asc_hint;
        }
        return true;
    }
    std::optional<bool> partition_order_hint() const override {
        if (!sorted_by_keys_per_tablet() && _t_lake_scan_node.__isset.partition_order_hint) {
            return _t_lake_scan_node.partition_order_hint;
        }
        return std::nullopt;
    }

    bool could_split() const { return _could_split; }

    bool could_split_physically() const { return _could_split_physically; }

    bool enable_lake_prepared_physical_split_scan() const {
        return !_is_grouped_scan && _enable_lake_prepared_physical_split_scan;
    }

    bool enable_prepared_split_chunk_source_reuse() const override {
        return enable_lake_prepared_physical_split_scan();
    }

    int64_t get_splitted_scan_rows() const { return splitted_scan_rows; }

protected:
    const int32_t _plan_node_id;
    const TLakeScanNode _t_lake_scan_node;
    const bool _is_grouped_scan;
    const bool _has_lake_scan_node;

    // for ut
    lake::TabletManager* _tablet_manager = nullptr;
    // for ut: the pool of the parallel metadata reads, instead of the load segment thread pool.
    ThreadPool* _metadata_load_pool = nullptr;

    // Tablet id -> row count, read by prepare_morsel_queues() for the split decisions of all the drivers.
    std::unordered_map<int64_t, int64_t> _preloaded_tablet_num_rows;
    bool _could_split = false;
    bool _could_split_physically = false;
    bool _enable_lake_prepared_physical_split_scan = false;
    int64_t splitted_scan_rows = 0;

private:
    Status validate_grouped_scan() const;
    Status validate_scan_range(const TScanRange& range) const;
    // The row count of the tablet of each of |scan_ranges|, read from its metadata at the range's version. When the
    // fragment has lake_tablet_num_rows_parallel_load_threshold or more ranges (|num_total_scan_ranges|, which spans
    // every driver's slice), the reads that miss the metadata cache run in parallel on the load segment thread pool.
    Status _get_tablet_num_rows(const std::vector<TScanRangeParams>& scan_ranges, size_t num_total_scan_ranges,
                                std::vector<int64_t>* tablet_num_rows) const;
    StatusOr<bool> _could_tablet_internal_parallel(const std::vector<TScanRangeParams>& scan_ranges,
                                                   int32_t pipeline_dop, size_t num_total_scan_ranges,
                                                   TTabletInternalParallelMode::type tablet_internal_parallel_mode,
                                                   int64_t* scan_dop, int64_t* splitted_scan_rows) const;
    StatusOr<int64_t> _compute_splitted_scan_rows() const;
    StatusOr<bool> _could_split_tablet_physically(const std::vector<TScanRangeParams>& scan_ranges) const;

    // Partition conjuncts used for BE-side dynamic partition pruning. Distinct from the
    // inherited `_partition_exprs` in DataSourceProvider which stores bucket expressions.
    std::vector<ExprContext*> _partition_conjunct_ctxs;
    // RuntimeState captured during init() for partition-conjunct evaluation.
    RuntimeState* _runtime_state = nullptr;
};

} // namespace starrocks::connector
