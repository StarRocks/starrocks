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

#include <cstdint>
#include <string>
#include <unordered_map>

namespace starrocks {

enum ReaderType {
    READER_QUERY = 0,
    READER_ALTER_TABLE = 1,
    READER_BASE_COMPACTION = 2,
    READER_CUMULATIVE_COMPACTION = 3,
    READER_CHECKSUM = 4,
    READER_BYPASS_QUERY = 5,
};

inline bool is_query(ReaderType reader_type) {
    return reader_type == READER_QUERY || reader_type == READER_BYPASS_QUERY;
}

inline bool is_compaction(ReaderType reader_type) {
    return reader_type == READER_BASE_COMPACTION || reader_type == READER_CUMULATIVE_COMPACTION;
}

// ReaderStatistics used to collect statistics when scan data from storage
struct OlapReaderStatistics {
    // Bytes read from remote storage, including those a lake reader read while preparing its splits, which are kept
    // apart from compressed_bytes_read_remote.
    int64_t remote_bytes_read_with_prepare() const {
        return compressed_bytes_read_remote + lake_prepared_tablet_bytes_read_remote +
               lake_prepared_seed_bytes_read_remote;
    }

    int64_t create_segment_iter_ns = 0;
    int64_t io_ns = 0;
    int64_t compressed_bytes_read = 0;

    int64_t decompress_ns = 0;
    int64_t uncompressed_bytes_read = 0;

    // total read bytes in memory
    int64_t bytes_read = 0;

    int64_t block_load_ns = 0;
    int64_t blocks_load = 0;
    int64_t block_fetch_ns = 0; // time of rowset reader's `next_batch()` call
    int64_t block_seek_num = 0;
    int64_t block_seek_ns = 0;

    int64_t decode_dict_ns = 0;
    int64_t decode_dict_count = 0; // rows * columns
    int64_t late_materialize_ns = 0;
    int64_t late_materialize_rows = 0; // number of rows that are late materialized after the filter

    int64_t raw_rows_read = 0;

    int64_t rows_vec_cond_filtered = 0;
    int64_t vec_cond_ns = 0;
    int64_t vec_cond_evaluate_ns = 0;
    int64_t rf_cond_input_rows = 0;
    int64_t rf_cond_output_rows = 0;
    int64_t rf_cond_evaluate_ns = 0;
    int64_t vec_cond_chunk_copy_ns = 0;
    int64_t branchless_cond_evaluate_ns = 0;
    int64_t expr_cond_evaluate_ns = 0;

    int64_t get_rowsets_ns = 0;
    int64_t get_delvec_ns = 0;
    int64_t get_delta_column_group_ns = 0;
    int64_t segment_init_ns = 0;
    int64_t column_iterator_init_ns = 0;
    int64_t bitmap_index_iterator_init_ns = 0;
    int64_t zone_map_filter_ns = 0;
    int64_t rows_key_range_filter_ns = 0;
    int64_t bf_filter_ns = 0;

    // ------ Remaining SegmentInit phases ------
    // Everything below runs inside segment_init_ns but had no timer of its own, so its cost showed up
    // only as the gap between SegmentInit and the sum of its children. Each is expected to be small;
    // they exist so that the residual is provably small rather than merely assumed to be.
    // Only the lake (shared-data) scan path reports these. SegmentIterator is shared, so it fills the
    // fields on both paths, but OlapChunkSource registers no counters for them: on shared-nothing they
    // stay inside the SegmentInit residual, exactly as before.
    // On the lake prepared-split path these same functions run under _get_prepared_pruned_row_ranges,
    // which writes into its own statistics object, so seed time never lands in these counters. Note that
    // it does not land anywhere else either: TabletReader::refine_initial_coarse_split_and_append_refined_tasks
    // folds only a selected set of fields into lake_prepared_seed_*, and none of the phases below is in it.
    // Those phases also do not re-run in the precomputed child, so on that path they stay part of the
    // unattributed remainder under SeedSegmentInitTime. Closing that is seed-parity work, not this change.
    int64_t segment_init_prepare_ns = 0;     // _init_column_access_paths + _check_low_cardinality_optimization
    int64_t rowid_range_filter_ns = 0;       // _get_row_ranges_by_rowid_range
    int64_t precomputed_range_filter_ns = 0; // _apply_precomputed_scan_range
    int64_t tablet_range_filter_ns = 0;      // _apply_tablet_range
    int64_t del_vector_apply_ns = 0;         // _apply_del_vector
    // split/reverse + range iterator construction + sparse-to-io-range conversion, i.e. the tail of
    // _init_scan_range_and_context after the last filtering phase.
    int64_t segment_init_finalize_ns = 0;

    // Predicate rewrite and context construction inside segment_init_ns. Reported by the lake scan path only.
    int64_t rewrite_predicates_ns = 0;
    // _init_context and _init_column_predicates together form the context build.
    int64_t init_context_ns = 0;

    int64_t segment_stats_filtered = 0;
    // Time spent in Segment::_prune_by_segment_zone_map, the counterpart of segment_stats_filtered.
    // This runs while the segment iterator is being created, not inside segment_init_ns, so the lake
    // connector reports it under CreateSegmentIter rather than under SegmentInit.
    int64_t segment_zone_map_filter_ns = 0;
    int64_t rows_key_range_filtered = 0;
    int64_t rows_after_key_range = 0;
    int64_t rows_key_range_num = 0;
    int64_t rows_stats_filtered = 0;
    int64_t rows_vector_index_filtered = 0;
    int64_t rows_bf_filtered = 0;
    int64_t rows_del_filtered = 0;
    // The part of rows_del_filtered removed after the rows were read, so counted in raw_rows_read.
    int64_t rows_del_filtered_after_read = 0;
    int64_t del_filter_ns = 0;
    // Rows a vector (ANN) query skipped from the row-level delete-predicate evaluation because their page's
    // zone map proved they match no delete predicate (see SegmentIterator::_apply_del_predicate).
    int64_t rows_del_predicate_zone_map_pruned = 0;

    int64_t total_pages_num = 0;
    int64_t cached_pages_num = 0;

    int64_t rows_bitmap_index_filtered = 0;
    int64_t bitmap_index_filter_timer = 0;
    // lake_scan_warm_index: the bitmap index pages the lookups asked for all at once ahead of reading them, and the
    // cache blocks those requests newly queued or joined.
    int64_t bitmap_index_prefetch_pages = 0;
    int64_t bitmap_index_prefetch_blocks = 0;
    int64_t vector_index_load_ns = 0;
    int64_t get_row_ranges_by_vector_index_timer = 0;
    int64_t vector_index_cache_lookup_ns = 0;
    int64_t vector_index_file_open_ns = 0;
    int64_t vector_index_read_file_ns = 0;
    int64_t vector_index_init_index_ns = 0;
    int64_t vector_index_searcher_init_ns = 0;
    int64_t vector_index_cache_hit_count = 0;
    int64_t vector_index_cache_miss_count = 0;
    int64_t vector_search_timer = 0;
    int64_t process_vector_distance_and_id_timer = 0;

    int64_t rows_del_vec_filtered = 0;

    int64_t gin_index_filter_ns = 0;
    int64_t rows_gin_filtered = 0;
    int64_t gin_prefix_filter_ns = 0;
    int64_t gin_ngram_filter_dict_ns = 0;
    int64_t gin_predicate_filter_dict_ns = 0;
    int64_t gin_dict_count = 0;
    int64_t gin_ngram_dict_count = 0;
    int64_t gin_ngram_dict_filtered = 0;
    int64_t gin_predicate_dict_filtered = 0;

    // How many times a rowset / segment was opened. A tablet scanned in parallel opens the same one once per
    // split, so these grow with the number of splits. The phy_* pair counts each rowset / segment once.
    int64_t rowsets_read_count = 0;
    int64_t segments_read_count = 0;
    int64_t phy_rowsets_count = 0;
    int64_t phy_segments_count = 0;
    int64_t total_columns_data_page_count = 0;

    int64_t runtime_stats_filtered = 0;

    int64_t read_pk_index_ns = 0;

    // ------ for lake tablet ------
    // Rows skipped by segment metadata filter (sort key range filtering).
    int64_t segment_metadata_filtered = 0;
    // Number of segments skipped by segment metadata filter.
    int64_t segments_metadata_filtered = 0;

    int64_t pages_from_local_disk = 0;

    int64_t compressed_bytes_read_local_disk = 0;
    int64_t compressed_bytes_write_local_disk = 0;
    int64_t compressed_bytes_read_remote = 0;
    // bytes read requested from be, same as compressed_bytes_read for local tablet
    int64_t compressed_bytes_read_request = 0;

    int64_t io_count = 0;
    int64_t io_count_local_disk = 0;
    int64_t io_count_remote = 0;
    int64_t io_count_request = 0;

    int64_t io_ns_read_local_disk = 0;
    int64_t io_ns_write_local_disk = 0;
    int64_t io_ns_remote = 0;

    int64_t prefetch_hit_count = 0;
    int64_t prefetch_wait_finish_ns = 0;
    int64_t prefetch_pending_ns = 0;

    // Shared-data remote read scheduler, while it runs: time the reads of this scan waited for their remote reads to be
    // admitted, time they waited for a cache block fill another read had started, and how many joined such a fill.
    // The fill wait overlaps the remote read time of the read that started the fill; neither wait is remote IO.
    int64_t remote_io_queue_wait_ns = 0;
    int64_t remote_io_fill_wait_ns = 0;
    int64_t remote_io_fill_joins = 0;
    // Read-ahead of the segment readers while the remote I/O scheduler is enabled (see SegmentPrefetchWindow): cache
    // blocks queued for fetching, blocks the scheduler refused because its queue was full, and page ranges handed to
    // warm_cache_async().
    int64_t remote_prefetch_blocks = 0;
    int64_t remote_prefetch_rejected_blocks = 0;
    int64_t remote_prefetch_ranges = 0;
    // Pages the read-ahead did not warm because their reads take them from the memory page cache.
    int64_t remote_prefetch_cached_pages = 0;
    // Segment readers whose read-ahead stopped at its first page because that page needed no fetch: it was cached, or
    // the scheduler, its queue full, refused to fetch it.
    int64_t remote_prefetch_idle_windows = 0;
    // Segment readers that started to read their late-materialized columns ahead.
    int64_t remote_prefetch_late_read_ahead = 0;
    // The first chunk of each segment reader, from its first get_next after it was opened or reused: how many, and
    // their wall time, so that starting readers cold shows apart from the steady read.
    int64_t segment_first_chunks = 0;
    int64_t segment_first_chunk_ns = 0;
    // Segment readers that started fetching their first blocks while the reader before them was still read
    // (ChunkIterator::start_read_ahead).
    int64_t segment_read_ahead_started = 0;

    // Segments whose footer was read on behalf of this reader, i.e. that were not already open. Only the
    // callers that pass their statistics to Segment::open count them.
    int64_t segments_opened = 0;

    int64_t lake_prepared_rowsets = 0;
    int64_t lake_prepared_segments = 0;
    int64_t lake_prepared_scan_rows = 0;
    int64_t lake_prepared_scan_ranges = 0;
    int64_t lake_reusable_segment_iter_created = 0;
    int64_t lake_reusable_segment_iter_reused = 0;
    // Time (ns) spent in the seed morsel's prepared-scan-range preparation (zonemap/bloom page-filter folding
    // + seek-range resolution). Only the seed pays this; refined children reuse the published range.
    int64_t lake_prepared_seed_ns = 0;
    // Breakdown of the seed prepare above, accumulated from the otherwise-discarded prepare-only
    // OlapReaderStatistics: where the seed's one-time per-segment prune spends its time / IO.
    int64_t lake_prepared_seed_io_ns = 0;
    int64_t lake_prepared_seed_io_count = 0;
    int64_t lake_prepared_seed_io_remote_ns = 0;
    int64_t lake_prepared_seed_io_count_remote = 0;
    int64_t lake_prepared_seed_bytes_read_remote = 0;
    int64_t lake_prepared_seed_segment_init_ns = 0;
    int64_t lake_prepared_seed_vector_index_load_ns = 0;
    int64_t lake_prepared_seed_get_row_ranges_by_vector_index_ns = 0;
    int64_t lake_prepared_seed_vector_index_cache_lookup_ns = 0;
    int64_t lake_prepared_seed_vector_index_file_open_ns = 0;
    int64_t lake_prepared_seed_vector_index_read_file_ns = 0;
    int64_t lake_prepared_seed_vector_index_init_index_ns = 0;
    int64_t lake_prepared_seed_vector_index_searcher_init_ns = 0;
    int64_t lake_prepared_seed_vector_index_cache_hit_count = 0;
    int64_t lake_prepared_seed_vector_index_cache_miss_count = 0;
    int64_t lake_prepared_seed_vector_search_ns = 0;
    int64_t lake_prepared_seed_process_vector_distance_and_id_ns = 0;
    int64_t lake_prepared_seed_rows_vector_index_filtered = 0;
    int64_t lake_prepared_seed_zonemap_ns = 0;
    int64_t lake_prepared_seed_zonemap_filtered_rows = 0;
    int64_t lake_prepared_seed_bf_ns = 0;
    int64_t lake_prepared_seed_bf_filtered_rows = 0;
    // Time (ns) the first scan task of a tablet spends preparing it for the prepared split: opening every
    // segment of every rowset (reading the footers that are not open yet) and building the initial coarse
    // splits (loading the short key index of each segment when the scan has key ranges). The fields below
    // break it down; the IO ones cover the footer and short key index reads.
    int64_t lake_prepared_tablet_prepare_ns = 0;
    int64_t lake_prepared_tablet_segment_open_ns = 0;
    // Candidate segment slots in rowsets reached by tablet preparation, including failed loads.
    int64_t lake_prepared_tablet_segments = 0;
    int64_t lake_prepared_tablet_segments_opened = 0;
    int64_t lake_prepared_tablet_io_ns = 0;
    int64_t lake_prepared_tablet_io_count = 0;
    int64_t lake_prepared_tablet_io_remote_ns = 0;
    int64_t lake_prepared_tablet_io_count_remote = 0;
    int64_t lake_prepared_tablet_bytes_read_remote = 0;
    // lake_scan_parallel_segment_open: segments whose footer was already open in the metadata cache, so the
    // tablet preparation took them as they are without a load task.
    int64_t lake_prepared_tablet_cached_segments = 0;
    // lake_scan_warm_index, for split and non-split query scans: segments with at least one warmed range, the
    // block-aligned ranges handed to warm_cache_async(), the cache blocks those calls newly queued or joined, and the
    // index roots skipped because the segment already holds them in memory.
    int64_t lake_prepared_tablet_warm_index_segments = 0;
    int64_t lake_prepared_tablet_warm_index_ranges = 0;
    int64_t lake_prepared_tablet_warm_index_blocks = 0;
    int64_t lake_prepared_tablet_warm_index_skipped = 0;
    // Segments the segment metadata filter excludes from the scan, so they were not warmed, nor, when the scan opened
    // the segments up front, opened.
    int64_t lake_prepared_tablet_warm_index_pruned_segments = 0;
    // Segments not warmed because their segment zone maps rule out every row.
    int64_t lake_prepared_tablet_warm_index_zone_map_pruned_segments = 0;
    // Segments a physical split plan skips because their segment zone maps rule out every row, so their short key
    // indexes were not loaded and no split reads them.
    int64_t lake_prepared_tablet_zone_map_pruned_segments = 0;
    // Rowsets of a non-split query scan whose iterators were built inline instead of on the rowset thread pool,
    // because every segment of the tablet was already open in the metadata cache.
    int64_t lake_prepared_tablet_inline_rowsets = 0;
    // ------ for lake tablet ------

    // ------ for json type, to count flat column ------
    // key: json absolute path, value: count
    int64_t json_flatten_ns = 0;
    int64_t json_cast_ns = 0;
    int64_t json_merge_ns = 0;
    int64_t json_init_ns = 0;
    std::unordered_map<std::string, int64_t> flat_json_hits;
    std::unordered_map<std::string, int64_t> merge_json_hits;
    std::unordered_map<std::string, int64_t> dynamic_json_hits;
    std::unordered_map<std::string, int64_t> extract_json_hits;

    // Counters for data sampling
    int64_t sample_time_ns = 0;               // Records the time to prepare sample, actual IO time is not included
    int64_t sample_size = 0;                  // Records the number of hits in the sample. Granularity can be BLOCK/PAGE
    int64_t sample_population_size = 0;       // Records the total number of samples. Granularity can be BLOCK/PAGE
    int64_t sample_build_histogram_count = 0; // Records the number of histogram built for sampling
    int64_t sample_build_histogram_time_ns = 0; // Records the time to build histogram

    // Add only counters produced since the previous snapshot. Parallel merge children keep
    // cumulative private counters (some readers consult their own totals) and publish snapshots
    // after each read; the consuming thread alone calls this helper on the shared destination.
    void add_delta(const OlapReaderStatistics& current, const OlapReaderStatistics& previous) {
        create_segment_iter_ns += current.create_segment_iter_ns - previous.create_segment_iter_ns;
        io_ns += current.io_ns - previous.io_ns;
        compressed_bytes_read += current.compressed_bytes_read - previous.compressed_bytes_read;
        decompress_ns += current.decompress_ns - previous.decompress_ns;
        uncompressed_bytes_read += current.uncompressed_bytes_read - previous.uncompressed_bytes_read;
        bytes_read += current.bytes_read - previous.bytes_read;
        block_load_ns += current.block_load_ns - previous.block_load_ns;
        blocks_load += current.blocks_load - previous.blocks_load;
        block_fetch_ns += current.block_fetch_ns - previous.block_fetch_ns;
        block_seek_num += current.block_seek_num - previous.block_seek_num;
        block_seek_ns += current.block_seek_ns - previous.block_seek_ns;
        decode_dict_ns += current.decode_dict_ns - previous.decode_dict_ns;
        decode_dict_count += current.decode_dict_count - previous.decode_dict_count;
        late_materialize_ns += current.late_materialize_ns - previous.late_materialize_ns;
        late_materialize_rows += current.late_materialize_rows - previous.late_materialize_rows;
        raw_rows_read += current.raw_rows_read - previous.raw_rows_read;
        rows_vec_cond_filtered += current.rows_vec_cond_filtered - previous.rows_vec_cond_filtered;
        vec_cond_ns += current.vec_cond_ns - previous.vec_cond_ns;
        vec_cond_evaluate_ns += current.vec_cond_evaluate_ns - previous.vec_cond_evaluate_ns;
        rf_cond_input_rows += current.rf_cond_input_rows - previous.rf_cond_input_rows;
        rf_cond_output_rows += current.rf_cond_output_rows - previous.rf_cond_output_rows;
        rf_cond_evaluate_ns += current.rf_cond_evaluate_ns - previous.rf_cond_evaluate_ns;
        vec_cond_chunk_copy_ns += current.vec_cond_chunk_copy_ns - previous.vec_cond_chunk_copy_ns;
        branchless_cond_evaluate_ns += current.branchless_cond_evaluate_ns - previous.branchless_cond_evaluate_ns;
        expr_cond_evaluate_ns += current.expr_cond_evaluate_ns - previous.expr_cond_evaluate_ns;
        get_rowsets_ns += current.get_rowsets_ns - previous.get_rowsets_ns;
        get_delvec_ns += current.get_delvec_ns - previous.get_delvec_ns;
        get_delta_column_group_ns += current.get_delta_column_group_ns - previous.get_delta_column_group_ns;
        segment_init_ns += current.segment_init_ns - previous.segment_init_ns;
        column_iterator_init_ns += current.column_iterator_init_ns - previous.column_iterator_init_ns;
        bitmap_index_iterator_init_ns += current.bitmap_index_iterator_init_ns - previous.bitmap_index_iterator_init_ns;
        zone_map_filter_ns += current.zone_map_filter_ns - previous.zone_map_filter_ns;
        rows_key_range_filter_ns += current.rows_key_range_filter_ns - previous.rows_key_range_filter_ns;
        bf_filter_ns += current.bf_filter_ns - previous.bf_filter_ns;
        segment_init_prepare_ns += current.segment_init_prepare_ns - previous.segment_init_prepare_ns;
        rowid_range_filter_ns += current.rowid_range_filter_ns - previous.rowid_range_filter_ns;
        precomputed_range_filter_ns += current.precomputed_range_filter_ns - previous.precomputed_range_filter_ns;
        tablet_range_filter_ns += current.tablet_range_filter_ns - previous.tablet_range_filter_ns;
        del_vector_apply_ns += current.del_vector_apply_ns - previous.del_vector_apply_ns;
        segment_init_finalize_ns += current.segment_init_finalize_ns - previous.segment_init_finalize_ns;
        rewrite_predicates_ns += current.rewrite_predicates_ns - previous.rewrite_predicates_ns;
        init_context_ns += current.init_context_ns - previous.init_context_ns;
        segment_stats_filtered += current.segment_stats_filtered - previous.segment_stats_filtered;
        segment_zone_map_filter_ns += current.segment_zone_map_filter_ns - previous.segment_zone_map_filter_ns;
        rows_key_range_filtered += current.rows_key_range_filtered - previous.rows_key_range_filtered;
        rows_after_key_range += current.rows_after_key_range - previous.rows_after_key_range;
        rows_key_range_num += current.rows_key_range_num - previous.rows_key_range_num;
        rows_stats_filtered += current.rows_stats_filtered - previous.rows_stats_filtered;
        rows_vector_index_filtered += current.rows_vector_index_filtered - previous.rows_vector_index_filtered;
        rows_bf_filtered += current.rows_bf_filtered - previous.rows_bf_filtered;
        rows_del_filtered += current.rows_del_filtered - previous.rows_del_filtered;
        del_filter_ns += current.del_filter_ns - previous.del_filter_ns;
        rows_del_predicate_zone_map_pruned +=
                current.rows_del_predicate_zone_map_pruned - previous.rows_del_predicate_zone_map_pruned;
        total_pages_num += current.total_pages_num - previous.total_pages_num;
        cached_pages_num += current.cached_pages_num - previous.cached_pages_num;
        rows_bitmap_index_filtered += current.rows_bitmap_index_filtered - previous.rows_bitmap_index_filtered;
        bitmap_index_filter_timer += current.bitmap_index_filter_timer - previous.bitmap_index_filter_timer;
        vector_index_load_ns += current.vector_index_load_ns - previous.vector_index_load_ns;
        get_row_ranges_by_vector_index_timer +=
                current.get_row_ranges_by_vector_index_timer - previous.get_row_ranges_by_vector_index_timer;
        vector_index_cache_lookup_ns += current.vector_index_cache_lookup_ns - previous.vector_index_cache_lookup_ns;
        vector_index_file_open_ns += current.vector_index_file_open_ns - previous.vector_index_file_open_ns;
        vector_index_read_file_ns += current.vector_index_read_file_ns - previous.vector_index_read_file_ns;
        vector_index_init_index_ns += current.vector_index_init_index_ns - previous.vector_index_init_index_ns;
        vector_index_searcher_init_ns += current.vector_index_searcher_init_ns - previous.vector_index_searcher_init_ns;
        vector_index_cache_hit_count += current.vector_index_cache_hit_count - previous.vector_index_cache_hit_count;
        vector_index_cache_miss_count += current.vector_index_cache_miss_count - previous.vector_index_cache_miss_count;
        vector_search_timer += current.vector_search_timer - previous.vector_search_timer;
        process_vector_distance_and_id_timer +=
                current.process_vector_distance_and_id_timer - previous.process_vector_distance_and_id_timer;
        rows_del_vec_filtered += current.rows_del_vec_filtered - previous.rows_del_vec_filtered;
        gin_index_filter_ns += current.gin_index_filter_ns - previous.gin_index_filter_ns;
        rows_gin_filtered += current.rows_gin_filtered - previous.rows_gin_filtered;
        gin_prefix_filter_ns += current.gin_prefix_filter_ns - previous.gin_prefix_filter_ns;
        gin_ngram_filter_dict_ns += current.gin_ngram_filter_dict_ns - previous.gin_ngram_filter_dict_ns;
        gin_predicate_filter_dict_ns += current.gin_predicate_filter_dict_ns - previous.gin_predicate_filter_dict_ns;
        gin_dict_count += current.gin_dict_count - previous.gin_dict_count;
        gin_ngram_dict_count += current.gin_ngram_dict_count - previous.gin_ngram_dict_count;
        gin_ngram_dict_filtered += current.gin_ngram_dict_filtered - previous.gin_ngram_dict_filtered;
        gin_predicate_dict_filtered += current.gin_predicate_dict_filtered - previous.gin_predicate_dict_filtered;
        rowsets_read_count += current.rowsets_read_count - previous.rowsets_read_count;
        segments_read_count += current.segments_read_count - previous.segments_read_count;
        phy_rowsets_count += current.phy_rowsets_count - previous.phy_rowsets_count;
        phy_segments_count += current.phy_segments_count - previous.phy_segments_count;
        total_columns_data_page_count += current.total_columns_data_page_count - previous.total_columns_data_page_count;
        runtime_stats_filtered += current.runtime_stats_filtered - previous.runtime_stats_filtered;
        read_pk_index_ns += current.read_pk_index_ns - previous.read_pk_index_ns;
        segment_metadata_filtered += current.segment_metadata_filtered - previous.segment_metadata_filtered;
        segments_metadata_filtered += current.segments_metadata_filtered - previous.segments_metadata_filtered;
        pages_from_local_disk += current.pages_from_local_disk - previous.pages_from_local_disk;
        compressed_bytes_read_local_disk +=
                current.compressed_bytes_read_local_disk - previous.compressed_bytes_read_local_disk;
        compressed_bytes_write_local_disk +=
                current.compressed_bytes_write_local_disk - previous.compressed_bytes_write_local_disk;
        compressed_bytes_read_remote += current.compressed_bytes_read_remote - previous.compressed_bytes_read_remote;
        compressed_bytes_read_request += current.compressed_bytes_read_request - previous.compressed_bytes_read_request;
        io_count += current.io_count - previous.io_count;
        io_count_local_disk += current.io_count_local_disk - previous.io_count_local_disk;
        io_count_remote += current.io_count_remote - previous.io_count_remote;
        io_count_request += current.io_count_request - previous.io_count_request;
        io_ns_read_local_disk += current.io_ns_read_local_disk - previous.io_ns_read_local_disk;
        io_ns_write_local_disk += current.io_ns_write_local_disk - previous.io_ns_write_local_disk;
        io_ns_remote += current.io_ns_remote - previous.io_ns_remote;
        prefetch_hit_count += current.prefetch_hit_count - previous.prefetch_hit_count;
        prefetch_wait_finish_ns += current.prefetch_wait_finish_ns - previous.prefetch_wait_finish_ns;
        prefetch_pending_ns += current.prefetch_pending_ns - previous.prefetch_pending_ns;
        segments_opened += current.segments_opened - previous.segments_opened;
        lake_prepared_rowsets += current.lake_prepared_rowsets - previous.lake_prepared_rowsets;
        lake_prepared_segments += current.lake_prepared_segments - previous.lake_prepared_segments;
        lake_prepared_scan_rows += current.lake_prepared_scan_rows - previous.lake_prepared_scan_rows;
        lake_prepared_scan_ranges += current.lake_prepared_scan_ranges - previous.lake_prepared_scan_ranges;
        lake_reusable_segment_iter_created +=
                current.lake_reusable_segment_iter_created - previous.lake_reusable_segment_iter_created;
        lake_reusable_segment_iter_reused +=
                current.lake_reusable_segment_iter_reused - previous.lake_reusable_segment_iter_reused;
        lake_prepared_seed_ns += current.lake_prepared_seed_ns - previous.lake_prepared_seed_ns;
        lake_prepared_seed_io_ns += current.lake_prepared_seed_io_ns - previous.lake_prepared_seed_io_ns;
        lake_prepared_seed_io_count += current.lake_prepared_seed_io_count - previous.lake_prepared_seed_io_count;
        lake_prepared_seed_io_remote_ns +=
                current.lake_prepared_seed_io_remote_ns - previous.lake_prepared_seed_io_remote_ns;
        lake_prepared_seed_io_count_remote +=
                current.lake_prepared_seed_io_count_remote - previous.lake_prepared_seed_io_count_remote;
        lake_prepared_seed_bytes_read_remote +=
                current.lake_prepared_seed_bytes_read_remote - previous.lake_prepared_seed_bytes_read_remote;
        lake_prepared_seed_segment_init_ns +=
                current.lake_prepared_seed_segment_init_ns - previous.lake_prepared_seed_segment_init_ns;
        lake_prepared_seed_vector_index_load_ns +=
                current.lake_prepared_seed_vector_index_load_ns - previous.lake_prepared_seed_vector_index_load_ns;
        lake_prepared_seed_get_row_ranges_by_vector_index_ns +=
                current.lake_prepared_seed_get_row_ranges_by_vector_index_ns -
                previous.lake_prepared_seed_get_row_ranges_by_vector_index_ns;
        lake_prepared_seed_vector_index_cache_lookup_ns += current.lake_prepared_seed_vector_index_cache_lookup_ns -
                                                           previous.lake_prepared_seed_vector_index_cache_lookup_ns;
        lake_prepared_seed_vector_index_file_open_ns += current.lake_prepared_seed_vector_index_file_open_ns -
                                                        previous.lake_prepared_seed_vector_index_file_open_ns;
        lake_prepared_seed_vector_index_read_file_ns += current.lake_prepared_seed_vector_index_read_file_ns -
                                                        previous.lake_prepared_seed_vector_index_read_file_ns;
        lake_prepared_seed_vector_index_init_index_ns += current.lake_prepared_seed_vector_index_init_index_ns -
                                                         previous.lake_prepared_seed_vector_index_init_index_ns;
        lake_prepared_seed_vector_index_searcher_init_ns += current.lake_prepared_seed_vector_index_searcher_init_ns -
                                                            previous.lake_prepared_seed_vector_index_searcher_init_ns;
        lake_prepared_seed_vector_index_cache_hit_count += current.lake_prepared_seed_vector_index_cache_hit_count -
                                                           previous.lake_prepared_seed_vector_index_cache_hit_count;
        lake_prepared_seed_vector_index_cache_miss_count += current.lake_prepared_seed_vector_index_cache_miss_count -
                                                            previous.lake_prepared_seed_vector_index_cache_miss_count;
        lake_prepared_seed_vector_search_ns +=
                current.lake_prepared_seed_vector_search_ns - previous.lake_prepared_seed_vector_search_ns;
        lake_prepared_seed_process_vector_distance_and_id_ns +=
                current.lake_prepared_seed_process_vector_distance_and_id_ns -
                previous.lake_prepared_seed_process_vector_distance_and_id_ns;
        lake_prepared_seed_rows_vector_index_filtered += current.lake_prepared_seed_rows_vector_index_filtered -
                                                         previous.lake_prepared_seed_rows_vector_index_filtered;
        lake_prepared_seed_zonemap_ns += current.lake_prepared_seed_zonemap_ns - previous.lake_prepared_seed_zonemap_ns;
        lake_prepared_seed_zonemap_filtered_rows +=
                current.lake_prepared_seed_zonemap_filtered_rows - previous.lake_prepared_seed_zonemap_filtered_rows;
        lake_prepared_seed_bf_ns += current.lake_prepared_seed_bf_ns - previous.lake_prepared_seed_bf_ns;
        lake_prepared_seed_bf_filtered_rows +=
                current.lake_prepared_seed_bf_filtered_rows - previous.lake_prepared_seed_bf_filtered_rows;
        lake_prepared_tablet_prepare_ns +=
                current.lake_prepared_tablet_prepare_ns - previous.lake_prepared_tablet_prepare_ns;
        lake_prepared_tablet_segment_open_ns +=
                current.lake_prepared_tablet_segment_open_ns - previous.lake_prepared_tablet_segment_open_ns;
        lake_prepared_tablet_segments += current.lake_prepared_tablet_segments - previous.lake_prepared_tablet_segments;
        lake_prepared_tablet_segments_opened +=
                current.lake_prepared_tablet_segments_opened - previous.lake_prepared_tablet_segments_opened;
        lake_prepared_tablet_io_ns += current.lake_prepared_tablet_io_ns - previous.lake_prepared_tablet_io_ns;
        lake_prepared_tablet_io_count += current.lake_prepared_tablet_io_count - previous.lake_prepared_tablet_io_count;
        lake_prepared_tablet_io_remote_ns +=
                current.lake_prepared_tablet_io_remote_ns - previous.lake_prepared_tablet_io_remote_ns;
        lake_prepared_tablet_io_count_remote +=
                current.lake_prepared_tablet_io_count_remote - previous.lake_prepared_tablet_io_count_remote;
        lake_prepared_tablet_bytes_read_remote +=
                current.lake_prepared_tablet_bytes_read_remote - previous.lake_prepared_tablet_bytes_read_remote;
        json_flatten_ns += current.json_flatten_ns - previous.json_flatten_ns;
        json_cast_ns += current.json_cast_ns - previous.json_cast_ns;
        json_merge_ns += current.json_merge_ns - previous.json_merge_ns;
        json_init_ns += current.json_init_ns - previous.json_init_ns;
        sample_time_ns += current.sample_time_ns - previous.sample_time_ns;
        sample_size += current.sample_size - previous.sample_size;
        sample_population_size += current.sample_population_size - previous.sample_population_size;
        sample_build_histogram_count += current.sample_build_histogram_count - previous.sample_build_histogram_count;
        sample_build_histogram_time_ns +=
                current.sample_build_histogram_time_ns - previous.sample_build_histogram_time_ns;
        rows_del_filtered_after_read += current.rows_del_filtered_after_read - previous.rows_del_filtered_after_read;
        bitmap_index_prefetch_pages += current.bitmap_index_prefetch_pages - previous.bitmap_index_prefetch_pages;
        bitmap_index_prefetch_blocks += current.bitmap_index_prefetch_blocks - previous.bitmap_index_prefetch_blocks;
        remote_io_queue_wait_ns += current.remote_io_queue_wait_ns - previous.remote_io_queue_wait_ns;
        remote_io_fill_wait_ns += current.remote_io_fill_wait_ns - previous.remote_io_fill_wait_ns;
        remote_io_fill_joins += current.remote_io_fill_joins - previous.remote_io_fill_joins;
        remote_prefetch_blocks += current.remote_prefetch_blocks - previous.remote_prefetch_blocks;
        remote_prefetch_rejected_blocks +=
                current.remote_prefetch_rejected_blocks - previous.remote_prefetch_rejected_blocks;
        remote_prefetch_ranges += current.remote_prefetch_ranges - previous.remote_prefetch_ranges;
        remote_prefetch_late_read_ahead +=
                current.remote_prefetch_late_read_ahead - previous.remote_prefetch_late_read_ahead;
        segment_first_chunks += current.segment_first_chunks - previous.segment_first_chunks;
        segment_first_chunk_ns += current.segment_first_chunk_ns - previous.segment_first_chunk_ns;
        segment_read_ahead_started += current.segment_read_ahead_started - previous.segment_read_ahead_started;
        lake_prepared_tablet_cached_segments +=
                current.lake_prepared_tablet_cached_segments - previous.lake_prepared_tablet_cached_segments;
        lake_prepared_tablet_warm_index_segments +=
                current.lake_prepared_tablet_warm_index_segments - previous.lake_prepared_tablet_warm_index_segments;
        lake_prepared_tablet_warm_index_ranges +=
                current.lake_prepared_tablet_warm_index_ranges - previous.lake_prepared_tablet_warm_index_ranges;
        lake_prepared_tablet_warm_index_blocks +=
                current.lake_prepared_tablet_warm_index_blocks - previous.lake_prepared_tablet_warm_index_blocks;
        lake_prepared_tablet_warm_index_skipped +=
                current.lake_prepared_tablet_warm_index_skipped - previous.lake_prepared_tablet_warm_index_skipped;
        lake_prepared_tablet_warm_index_pruned_segments += current.lake_prepared_tablet_warm_index_pruned_segments -
                                                           previous.lake_prepared_tablet_warm_index_pruned_segments;
        lake_prepared_tablet_warm_index_zone_map_pruned_segments +=
                current.lake_prepared_tablet_warm_index_zone_map_pruned_segments -
                previous.lake_prepared_tablet_warm_index_zone_map_pruned_segments;
        lake_prepared_tablet_zone_map_pruned_segments += current.lake_prepared_tablet_zone_map_pruned_segments -
                                                         previous.lake_prepared_tablet_zone_map_pruned_segments;
        lake_prepared_tablet_inline_rowsets +=
                current.lake_prepared_tablet_inline_rowsets - previous.lake_prepared_tablet_inline_rowsets;
        const auto add_map_delta = [](auto& destination, const auto& now, const auto& before) {
            for (const auto& [key, value] : now) {
                const auto it = before.find(key);
                destination[key] += value - (it == before.end() ? 0 : it->second);
            }
        };
        add_map_delta(flat_json_hits, current.flat_json_hits, previous.flat_json_hits);
        add_map_delta(merge_json_hits, current.merge_json_hits, previous.merge_json_hits);
        add_map_delta(dynamic_json_hits, current.dynamic_json_hits, previous.dynamic_json_hits);
        add_map_delta(extract_json_hits, current.extract_json_hits, previous.extract_json_hits);
    }

    // Adds the remote read scheduler waits of |other|. Every path that moves the IO of one statistics object into
    // another adds these as well, or the waits of those reads never reach the profile.
    void add_remote_io_waits(const OlapReaderStatistics& other) {
        remote_io_queue_wait_ns += other.remote_io_queue_wait_ns;
        remote_io_fill_wait_ns += other.remote_io_fill_wait_ns;
        remote_io_fill_joins += other.remote_io_fill_joins;
    }

    // Merge task-local reader statistics after parallel rowset reads. Include every counter so
    // the existing query and load profiles retain their complete totals.
    void merge_from(const OlapReaderStatistics& other) {
        create_segment_iter_ns += other.create_segment_iter_ns;
        io_ns += other.io_ns;
        compressed_bytes_read += other.compressed_bytes_read;
        decompress_ns += other.decompress_ns;
        uncompressed_bytes_read += other.uncompressed_bytes_read;
        bytes_read += other.bytes_read;
        block_load_ns += other.block_load_ns;
        blocks_load += other.blocks_load;
        block_fetch_ns += other.block_fetch_ns;
        block_seek_num += other.block_seek_num;
        block_seek_ns += other.block_seek_ns;
        decode_dict_ns += other.decode_dict_ns;
        decode_dict_count += other.decode_dict_count;
        late_materialize_ns += other.late_materialize_ns;
        late_materialize_rows += other.late_materialize_rows;
        raw_rows_read += other.raw_rows_read;
        rows_vec_cond_filtered += other.rows_vec_cond_filtered;
        vec_cond_ns += other.vec_cond_ns;
        vec_cond_evaluate_ns += other.vec_cond_evaluate_ns;
        rf_cond_input_rows += other.rf_cond_input_rows;
        rf_cond_output_rows += other.rf_cond_output_rows;
        rf_cond_evaluate_ns += other.rf_cond_evaluate_ns;
        vec_cond_chunk_copy_ns += other.vec_cond_chunk_copy_ns;
        branchless_cond_evaluate_ns += other.branchless_cond_evaluate_ns;
        expr_cond_evaluate_ns += other.expr_cond_evaluate_ns;
        get_rowsets_ns += other.get_rowsets_ns;
        get_delvec_ns += other.get_delvec_ns;
        get_delta_column_group_ns += other.get_delta_column_group_ns;
        segment_init_ns += other.segment_init_ns;
        column_iterator_init_ns += other.column_iterator_init_ns;
        bitmap_index_iterator_init_ns += other.bitmap_index_iterator_init_ns;
        segment_init_prepare_ns += other.segment_init_prepare_ns;
        rowid_range_filter_ns += other.rowid_range_filter_ns;
        precomputed_range_filter_ns += other.precomputed_range_filter_ns;
        tablet_range_filter_ns += other.tablet_range_filter_ns;
        del_vector_apply_ns += other.del_vector_apply_ns;
        segment_init_finalize_ns += other.segment_init_finalize_ns;
        rewrite_predicates_ns += other.rewrite_predicates_ns;
        init_context_ns += other.init_context_ns;
        zone_map_filter_ns += other.zone_map_filter_ns;
        rows_key_range_filter_ns += other.rows_key_range_filter_ns;
        bf_filter_ns += other.bf_filter_ns;
        segment_stats_filtered += other.segment_stats_filtered;
        segment_zone_map_filter_ns += other.segment_zone_map_filter_ns;
        rows_key_range_filtered += other.rows_key_range_filtered;
        rows_after_key_range += other.rows_after_key_range;
        rows_key_range_num += other.rows_key_range_num;
        rows_stats_filtered += other.rows_stats_filtered;
        rows_vector_index_filtered += other.rows_vector_index_filtered;
        rows_bf_filtered += other.rows_bf_filtered;
        rows_del_filtered += other.rows_del_filtered;
        rows_del_filtered_after_read += other.rows_del_filtered_after_read;
        del_filter_ns += other.del_filter_ns;
        rows_del_predicate_zone_map_pruned += other.rows_del_predicate_zone_map_pruned;
        total_pages_num += other.total_pages_num;
        cached_pages_num += other.cached_pages_num;
        rows_bitmap_index_filtered += other.rows_bitmap_index_filtered;
        bitmap_index_filter_timer += other.bitmap_index_filter_timer;
        bitmap_index_prefetch_pages += other.bitmap_index_prefetch_pages;
        bitmap_index_prefetch_blocks += other.bitmap_index_prefetch_blocks;
        vector_index_load_ns += other.vector_index_load_ns;
        get_row_ranges_by_vector_index_timer += other.get_row_ranges_by_vector_index_timer;
        vector_index_cache_lookup_ns += other.vector_index_cache_lookup_ns;
        vector_index_file_open_ns += other.vector_index_file_open_ns;
        vector_index_read_file_ns += other.vector_index_read_file_ns;
        vector_index_init_index_ns += other.vector_index_init_index_ns;
        vector_index_searcher_init_ns += other.vector_index_searcher_init_ns;
        vector_index_cache_hit_count += other.vector_index_cache_hit_count;
        vector_index_cache_miss_count += other.vector_index_cache_miss_count;
        vector_search_timer += other.vector_search_timer;
        process_vector_distance_and_id_timer += other.process_vector_distance_and_id_timer;
        rows_del_vec_filtered += other.rows_del_vec_filtered;
        gin_index_filter_ns += other.gin_index_filter_ns;
        rows_gin_filtered += other.rows_gin_filtered;
        gin_prefix_filter_ns += other.gin_prefix_filter_ns;
        gin_ngram_filter_dict_ns += other.gin_ngram_filter_dict_ns;
        gin_predicate_filter_dict_ns += other.gin_predicate_filter_dict_ns;
        gin_dict_count += other.gin_dict_count;
        gin_ngram_dict_count += other.gin_ngram_dict_count;
        gin_ngram_dict_filtered += other.gin_ngram_dict_filtered;
        gin_predicate_dict_filtered += other.gin_predicate_dict_filtered;
        rowsets_read_count += other.rowsets_read_count;
        segments_read_count += other.segments_read_count;
        phy_rowsets_count += other.phy_rowsets_count;
        phy_segments_count += other.phy_segments_count;
        total_columns_data_page_count += other.total_columns_data_page_count;
        runtime_stats_filtered += other.runtime_stats_filtered;
        read_pk_index_ns += other.read_pk_index_ns;
        segment_metadata_filtered += other.segment_metadata_filtered;
        segments_metadata_filtered += other.segments_metadata_filtered;
        pages_from_local_disk += other.pages_from_local_disk;
        compressed_bytes_read_local_disk += other.compressed_bytes_read_local_disk;
        compressed_bytes_write_local_disk += other.compressed_bytes_write_local_disk;
        compressed_bytes_read_remote += other.compressed_bytes_read_remote;
        compressed_bytes_read_request += other.compressed_bytes_read_request;
        io_count += other.io_count;
        io_count_local_disk += other.io_count_local_disk;
        io_count_remote += other.io_count_remote;
        io_count_request += other.io_count_request;
        io_ns_read_local_disk += other.io_ns_read_local_disk;
        io_ns_write_local_disk += other.io_ns_write_local_disk;
        io_ns_remote += other.io_ns_remote;
        prefetch_hit_count += other.prefetch_hit_count;
        prefetch_wait_finish_ns += other.prefetch_wait_finish_ns;
        prefetch_pending_ns += other.prefetch_pending_ns;
        add_remote_io_waits(other);
        remote_prefetch_blocks += other.remote_prefetch_blocks;
        remote_prefetch_rejected_blocks += other.remote_prefetch_rejected_blocks;
        remote_prefetch_ranges += other.remote_prefetch_ranges;
        remote_prefetch_cached_pages += other.remote_prefetch_cached_pages;
        remote_prefetch_idle_windows += other.remote_prefetch_idle_windows;
        remote_prefetch_late_read_ahead += other.remote_prefetch_late_read_ahead;
        segment_first_chunks += other.segment_first_chunks;
        segment_first_chunk_ns += other.segment_first_chunk_ns;
        segment_read_ahead_started += other.segment_read_ahead_started;
        lake_prepared_rowsets += other.lake_prepared_rowsets;
        lake_prepared_segments += other.lake_prepared_segments;
        lake_prepared_scan_rows += other.lake_prepared_scan_rows;
        lake_prepared_scan_ranges += other.lake_prepared_scan_ranges;
        lake_reusable_segment_iter_created += other.lake_reusable_segment_iter_created;
        lake_reusable_segment_iter_reused += other.lake_reusable_segment_iter_reused;
        lake_prepared_seed_ns += other.lake_prepared_seed_ns;
        lake_prepared_seed_io_ns += other.lake_prepared_seed_io_ns;
        lake_prepared_seed_io_count += other.lake_prepared_seed_io_count;
        lake_prepared_seed_io_remote_ns += other.lake_prepared_seed_io_remote_ns;
        lake_prepared_seed_io_count_remote += other.lake_prepared_seed_io_count_remote;
        lake_prepared_seed_bytes_read_remote += other.lake_prepared_seed_bytes_read_remote;
        lake_prepared_tablet_prepare_ns += other.lake_prepared_tablet_prepare_ns;
        lake_prepared_tablet_segment_open_ns += other.lake_prepared_tablet_segment_open_ns;
        lake_prepared_tablet_segments += other.lake_prepared_tablet_segments;
        lake_prepared_tablet_segments_opened += other.lake_prepared_tablet_segments_opened;
        lake_prepared_tablet_io_ns += other.lake_prepared_tablet_io_ns;
        lake_prepared_tablet_io_count += other.lake_prepared_tablet_io_count;
        lake_prepared_tablet_io_remote_ns += other.lake_prepared_tablet_io_remote_ns;
        lake_prepared_tablet_io_count_remote += other.lake_prepared_tablet_io_count_remote;
        lake_prepared_tablet_bytes_read_remote += other.lake_prepared_tablet_bytes_read_remote;
        lake_prepared_tablet_cached_segments += other.lake_prepared_tablet_cached_segments;
        lake_prepared_tablet_warm_index_segments += other.lake_prepared_tablet_warm_index_segments;
        lake_prepared_tablet_warm_index_ranges += other.lake_prepared_tablet_warm_index_ranges;
        lake_prepared_tablet_warm_index_blocks += other.lake_prepared_tablet_warm_index_blocks;
        lake_prepared_tablet_warm_index_skipped += other.lake_prepared_tablet_warm_index_skipped;
        lake_prepared_tablet_warm_index_pruned_segments += other.lake_prepared_tablet_warm_index_pruned_segments;
        lake_prepared_tablet_warm_index_zone_map_pruned_segments +=
                other.lake_prepared_tablet_warm_index_zone_map_pruned_segments;
        lake_prepared_tablet_zone_map_pruned_segments += other.lake_prepared_tablet_zone_map_pruned_segments;
        lake_prepared_tablet_inline_rowsets += other.lake_prepared_tablet_inline_rowsets;
        lake_prepared_seed_segment_init_ns += other.lake_prepared_seed_segment_init_ns;
        lake_prepared_seed_vector_index_load_ns += other.lake_prepared_seed_vector_index_load_ns;
        lake_prepared_seed_get_row_ranges_by_vector_index_ns +=
                other.lake_prepared_seed_get_row_ranges_by_vector_index_ns;
        lake_prepared_seed_vector_index_cache_lookup_ns += other.lake_prepared_seed_vector_index_cache_lookup_ns;
        lake_prepared_seed_vector_index_file_open_ns += other.lake_prepared_seed_vector_index_file_open_ns;
        lake_prepared_seed_vector_index_read_file_ns += other.lake_prepared_seed_vector_index_read_file_ns;
        lake_prepared_seed_vector_index_init_index_ns += other.lake_prepared_seed_vector_index_init_index_ns;
        lake_prepared_seed_vector_index_searcher_init_ns += other.lake_prepared_seed_vector_index_searcher_init_ns;
        lake_prepared_seed_vector_index_cache_hit_count += other.lake_prepared_seed_vector_index_cache_hit_count;
        lake_prepared_seed_vector_index_cache_miss_count += other.lake_prepared_seed_vector_index_cache_miss_count;
        lake_prepared_seed_vector_search_ns += other.lake_prepared_seed_vector_search_ns;
        lake_prepared_seed_process_vector_distance_and_id_ns +=
                other.lake_prepared_seed_process_vector_distance_and_id_ns;
        lake_prepared_seed_rows_vector_index_filtered += other.lake_prepared_seed_rows_vector_index_filtered;
        lake_prepared_seed_zonemap_ns += other.lake_prepared_seed_zonemap_ns;
        lake_prepared_seed_zonemap_filtered_rows += other.lake_prepared_seed_zonemap_filtered_rows;
        lake_prepared_seed_bf_ns += other.lake_prepared_seed_bf_ns;
        lake_prepared_seed_bf_filtered_rows += other.lake_prepared_seed_bf_filtered_rows;
        json_flatten_ns += other.json_flatten_ns;
        json_cast_ns += other.json_cast_ns;
        json_merge_ns += other.json_merge_ns;
        json_init_ns += other.json_init_ns;
        sample_time_ns += other.sample_time_ns;
        sample_size += other.sample_size;
        sample_population_size += other.sample_population_size;
        sample_build_histogram_count += other.sample_build_histogram_count;
        sample_build_histogram_time_ns += other.sample_build_histogram_time_ns;
        auto merge_hits = [](auto* dst, const auto& src) {
            for (const auto& [key, count] : src) {
                (*dst)[key] += count;
            }
        };
        merge_hits(&flat_json_hits, other.flat_json_hits);
        merge_hits(&merge_json_hits, other.merge_json_hits);
        merge_hits(&dynamic_json_hits, other.dynamic_json_hits);
        merge_hits(&extract_json_hits, other.extract_json_hits);
    }
};

// OlapWriterStatistics used to collect statistics when write data to storage
struct OlapWriterStatistics {
    int64_t write_remote_ns = 0;    // how much time is spent on write
    int64_t bytes_write_remote = 0; // how many bytes are written
    int64_t segment_count = 0;      // how many files are written
};

const char* const kBytesReadLocalDisk = "bytes_read_local_disk";
const char* const kBytesWriteLocalDisk = "bytes_write_local_disk";
const char* const kBytesReadRemote = "bytes_read_remote";
const char* const kBytesWriteRemote = "bytes_write_remote";
const char* const kIOCountLocalDisk = "io_count_local_disk";
const char* const kIOCountRemote = "io_count_remote";
const char* const kIONsReadLocalDisk = "io_ns_read_local_disk";
const char* const kIONsWriteLocalDisk = "io_ns_write_local_disk";
const char* const kIONsReadRemote = "io_ns_read_remote";
const char* const kIONsWriteRemote = "io_ns_write_remote";
const char* const kPrefetchHitCount = "prefetch_hit_count";
const char* const kPrefetchWaitFinishNs = "prefetch_wait_finish_ns";
const char* const kPrefetchPendingNs = "prefetch_pending_ns";
const char* const kRemoteQueueWaitNs = "remote_queue_wait_ns";
const char* const kRemoteFillWaitNs = "remote_fill_wait_ns";
const char* const kRemoteFillJoins = "remote_fill_joins";
const char* const kPrefetchBlocksSubmitted = "prefetch_blocks_submitted";
const char* const kPrefetchBlocksRejected = "prefetch_blocks_rejected";

} // namespace starrocks
