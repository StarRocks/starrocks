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

#include "storage/rowset/vector_index_evaluator.h"

#include <algorithm>
#include <boost/algorithm/string/predicate.hpp>
#include <cmath>
#include <limits>
#include <queue>
#include <utility>

#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/field.h"
#include "column/nullable_column.h"
#include "common/config_vector_index_fwd.h"
#include "common/runtime_profile.h"
#include "fmt/format.h"
#include "fs/fs.h"
#include "glog/logging.h"
#include "gutil/casts.h"
#include "gutil/strings/substitute.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/vector/tenann/del_id_filter.h"
#include "storage/index/vector/vector_index_reader.h"
#include "storage/index/vector/vector_index_reader_factory.h"
#include "storage/lake/filenames.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/storage_env.h"
#include "storage/tablet_index.h"
#include "storage_primitive/predicate_tree/predicate_tree.h"
#include "storage_primitive/roaring2range.h"
#include "storage_primitive/schema_helper.h"
#include "storage_primitive/storage_stats.h"
#include "storage_primitive/vector_search_option.h"
#include "types/type_info.h"

namespace starrocks {

namespace {

// Single home of the vector_range orientation: result_order 0 (ascending, l2) keeps distance <=
// range; descending (cosine/IP) keeps similarity >= range. Bounds are inclusive, matching the FE's
// `<=` / `>=` conjunct forms.
inline bool within_vector_range(float d, float range, bool ascending) {
    return ascending ? d <= range : d >= range;
}

StatusOr<VectorMetricType> get_vector_metric_type(const TabletIndex& index) {
    auto it = index.common_properties().find("metric_type");
    if (it == index.common_properties().end()) {
        return Status::InvalidArgument("metric_type is missing from vector index metadata");
    }
    if (boost::iequals(it->second, "l2_distance")) {
        return VectorMetricType::kL2Distance;
    }
    if (boost::iequals(it->second, "cosine_similarity")) {
        return VectorMetricType::kCosineSimilarity;
    }
    if (boost::iequals(it->second, "inner_product")) {
        return VectorMetricType::kInnerProduct;
    }
    return Status::InvalidArgument(fmt::format("unsupported vector metric_type: {}", it->second));
}

Status get_row_ranges_by_row_ids(std::vector<int64_t>* result_ids, SparseRange<>* r) {
    if (result_ids->empty()) {
        return Status::OK();
    }

    std::sort(result_ids->begin(), result_ids->end());

    // filter -1 above
    auto first_valid_id_iter = std::upper_bound(result_ids->begin(), result_ids->end(), -1);
    if (first_valid_id_iter == result_ids->end()) {
        // All elements are less than 0
        return Status::OK();
    }

    int64_t range_start = *first_valid_id_iter;
    int64_t range_end = range_start + 1;

    for (auto it = first_valid_id_iter + 1; it != result_ids->end(); ++it) {
        if (*it == range_end) {
            ++range_end;
        } else {
            r->add(Range<>(range_start, range_end));
            range_start = *it;
            range_end = range_start + 1;
        }
    }

    r->add(Range<>(range_start, range_end));

    return Status::OK();
}

} // namespace

StatusOr<ColumnPtr> resolve_brute_force_vector_column(const Chunk* chunk, const Chunk* dict_chunk,
                                                      ColumnId vec_col_id) {
    if (chunk != nullptr && chunk->is_cid_exist(vec_col_id)) {
        return chunk->get_column_by_id(vec_col_id);
    }
    if (dict_chunk != nullptr && dict_chunk->is_cid_exist(vec_col_id)) {
        return dict_chunk->get_column_by_id(vec_col_id);
    }
    // Chunk::get_column_by_id with a missing cid default-inserts into the internal index map
    // and returns _columns[0]. Downcasting that arbitrary column to ArrayColumn in
    // _brute_force_distance_column would corrupt memory and crash in a release build. Fail
    // loudly instead — this indicates that the planner's late-materialization pruning let
    // through a query without keeping the embedding column eager, despite VectorIndexReadiness
    // reporting the index as ready.
    return Status::InternalError(
            strings::Substitute("brute-force vector fallback: vector column $0 missing in both output chunk "
                                "and _dict_chunk; late-materialization pruned a column that the BE still needs",
                                vec_col_id));
}

VectorIndexEvaluator::VectorIndexEvaluator(std::shared_ptr<const VectorSearchOption> option)
        : _option(std::move(option)),
          _vector_distance_column_name(_option->vector_distance_column_name),
          _vector_column_id(_option->vector_column_id),
          _vector_slot_id(_option->vector_slot_id),
          _query_params(_option->query_params),
          _vector_range(_option->vector_range),
          // The explicit bit supports negative similarity thresholds. The fallback keeps manually
          // constructed/legacy options that use the old non-negative sentinel convention working.
          _has_vector_range(_option->has_vector_range || _option->vector_range >= 0),
          _result_order(_option->result_order),
          _refine_distance(_option->refine_distance) {
    if (_has_vector_range && _refine_distance) {
        _k = _option->k * _option->pq_refine_factor * _option->k_factor;
    } else {
        _k = _option->k * _option->k_factor;
    }
    // Clamp to >= 1: k * a fractional k_factor/pq_refine_factor can truncate to 0, and the top-k
    // heap in _exact_search_over_candidates would then admit no row and return an empty result set.
    _k = std::max<int64_t>(1, _k);
}

VectorIndexEvaluator::~VectorIndexEvaluator() = default;

Status VectorIndexEvaluator::_probe_index_file(const Segment& segment, FileInfo* vi_file,
                                               const std::shared_ptr<TabletIndex>& tablet_index_meta,
                                               OlapReaderStatistics* stats) {
#ifdef WITH_TENANN
    auto* vector_index_cache = StorageEnv::GetInstance()->vector_index_cache();
    if (vector_index_cache == nullptr) {
        return Status::InternalError("StorageEnv vector index cache is not initialized");
    }
    DCHECK(stats != nullptr);

    VectorIndexReaderFactory factory(*vector_index_cache);
    VectorIndexReaderInitOptions options{
            .segment_num_rows = static_cast<size_t>(segment.num_rows()),
            .query_k = static_cast<int>(_k),
            .refine_distance = _refine_distance,
            .stats = *stats,
    };
    ASSIGN_OR_RETURN(auto result, factory.probe(*vi_file, tablet_index_meta, _query_params, options));
    if (result.state == VectorIndexReaderInitResult::kFallback) {
        _use_vector_index = false;
        return Status::OK();
    }
    if (result.pending.has_value()) {
        _pending_load = std::make_shared<VectorIndexPendingLoad>(std::move(*result.pending));
        return Status::OK();
    }
    DCHECK(result.reader != nullptr);
    _ann_reader = std::move(result.reader);
    return Status::OK();
#else
    return Status::OK();
#endif
}

StatusOr<bool> VectorIndexEvaluator::_load_pending_index(OlapReaderStatistics* stats) {
#ifdef WITH_TENANN
    DCHECK(_pending_load != nullptr);
    auto* vector_index_cache = StorageEnv::GetInstance()->vector_index_cache();
    if (vector_index_cache == nullptr) {
        return Status::InternalError("StorageEnv vector index cache is not initialized");
    }
    // Moved out first: a load that falls back is not retried by a reused iterator.
    std::shared_ptr<VectorIndexPendingLoad> pending = std::move(_pending_load);
    int64_t load_ns = 0;
    auto result = [&]() {
        SCOPED_RAW_TIMER(&load_ns);
        return VectorIndexReaderFactory(*vector_index_cache).load(std::move(*pending), *stats);
    }();
    // The caller runs under the VectorIndexSearch timer; report the read as VectorIndexLoad, as init() does.
    stats->vector_index_load_ns += load_ns;
    stats->get_row_ranges_by_vector_index_timer -= load_ns;
    RETURN_IF_ERROR(result.status());
    if (result->state == VectorIndexReaderInitResult::kFallback) {
        return false;
    }
    DCHECK(result->reader != nullptr);
    _ann_reader = std::move(result->reader);
    return true;
#else
    return false;
#endif
}

// Sets up brute-force fallback state and returns the vector data column when the read schema lacks it.
StatusOr<FieldPtr> VectorIndexEvaluator::_setup_brute_force_fallback(const Segment& segment, const TabletIndex& index,
                                                                     const Schema& read_schema) {
    int32_t vector_col_uid = index.col_unique_ids()[0];
    _use_vector_index = false;
    _use_brute_force = true;
    _vector_data_column_uid = vector_col_uid;
    ASSIGN_OR_RETURN(_metric_type, get_vector_metric_type(index));

    // Check if the vector column is already in the read schema
    for (const auto& field : read_schema.fields()) {
        if (field->uid() == vector_col_uid) {
            _vector_data_column_id = field->id();
            return FieldPtr();
        }
    }

    // Not in schema (pruned by FE) — add it
    int32_t col_idx = segment.tablet_schema().field_index(vector_col_uid);
    if (col_idx < 0) {
        // Schema/index metadata mismatch: the index references a column the segment does not have.
        // There is no embedding to score against, so fail loudly rather than emitting a chunk whose
        // distance slot is never populated (a silent wrong/empty result downstream).
        return Status::InternalError(
                fmt::format("vector index references column uid {} absent from tablet schema (segment {})",
                            vector_col_uid, segment.file_name()));
    }

    const auto& col = segment.tablet_schema().column(col_idx);
    ColumnId cid = static_cast<ColumnId>(col_idx);
    auto field = std::make_shared<Field>(StorageSchemaHelper::convert_field(cid, col));
    _vector_data_column_id = cid;
    _added_vector_data_column = true;
    return field;
}

// Probes the .vi: a cache hit opens the ANN reader, a .vi not in memory is left for evaluate() to read once the
// filters show the search needs it. If the index is unusable, sets up brute force for the trust path (refine
// recomputes above the scan). Runs before column iterators are created so the fallback's embedding column is read.
StatusOr<FieldPtr> VectorIndexEvaluator::init(const Segment& segment, const SegmentReadOptions& opts,
                                              const DeltaColumnGroupList& dcgs, const Schema& read_schema,
                                              bool post_iterator_filtering) {
    _segment_file_name = segment.file_name();
    if (!_use_vector_index) {
        return FieldPtr();
    }

    // Locate the vector index (needed to open the .vi or to build a brute-force fallback).
    std::shared_ptr<TabletIndex> tablet_index_meta;
    for (const auto& index : *segment.tablet_schema().indexes()) {
        if (index.index_type() == VECTOR && !index.col_unique_ids().empty()) {
            tablet_index_meta = std::make_shared<TabletIndex>(index);
            break;
        }
    }
    if (!tablet_index_meta) {
        // Vector query but no VECTOR index in this segment's schema -- fail rather than deref a null reader.
        return Status::InternalError(
                fmt::format("vector index is missing from the schema of segment {}", segment.file_name()));
    }

    // A column-mode partial update moves the vector column into a .cols file, which this segment's .vi does
    // not index: searching the .vi would rank rows by their old vectors.
    const ColumnUID vector_col_uid = tablet_index_meta->col_unique_ids()[0];
    const bool vector_column_in_dcg = std::any_of(
            dcgs.begin(), dcgs.end(), [&](const auto& dcg) { return dcg->get_column_idx(vector_col_uid).first >= 0; });
    if (segment.skip_vector_index() || vector_column_in_dcg) {
        // Footer marks no .vi for this segment, or the .vi is stale.
        _use_vector_index = false;
    } else {
#ifdef WITH_TENANN
        std::string index_path;
        if (opts.belonged_to_cloud_native) {
            // Owner tablet id for the .vi name, filled from SegmentMetadataPB by lake Rowset::read()
            // (the only producer of belonged_to_cloud_native) for every vector-indexed segment;
            // kLegacyVectorIndexUid for a segment written before the uid existed.
            index_path = lake::gen_vector_index_path_from_segment_path(
                    segment.file_name(), opts.segment_vector_index_uid, tablet_index_meta->index_id());
        } else {
            index_path = IndexDescriptor::vector_index_file_path(opts.rowset_path, opts.rowsetid.to_string(),
                                                                 segment.id(), tablet_index_meta->index_id());
        }
        // Hold the FileSystem by shared_ptr: the .vi reader built from it lands in the tenann
        // index cache and outlives this iterator, so a raw Segment::file_system() would dangle.
        FileInfo vi_file{.path = index_path};
        if (opts.belonged_to_cloud_native) {
            vi_file.fs = segment.shared_file_system();
        }
        // Turns off _use_vector_index on a runtime NotFound / not-supported.
        {
            SCOPED_RAW_TIMER(&opts.stats->vector_index_load_ns);
            RETURN_IF_ERROR(_probe_index_file(segment, &vi_file, tablet_index_meta, opts.stats));
        }
#else
        _use_vector_index = false; // no TenANN
#endif
    }

    if (!_use_vector_index && !_refine_distance) {
        // No usable index: trust needs brute-force to produce the distance column; refine recomputes above.
        return _setup_brute_force_fallback(segment, *tablet_index_meta, read_schema);
    }

    if (_use_vector_index) {
        // Exact rescans reached from the ANN route still need the logical metric from tablet metadata.
        ASSIGN_OR_RETURN(_metric_type, get_vector_metric_type(*tablet_index_meta));
    }

    // Decide PRE vs brute now: routing to brute must add the embedding column to the read schema before
    // its column iterators are created.
    if (_use_vector_index) {
        // PRE picks the top-k inside the segment, so anything that drops rows above the iterator --
        // an above-iterator predicate, or a runtime filter evaluated after the per-segment ANN -- can
        // make it under-return. When the underfill fallback is enabled, route those queries to exact
        // brute-force (the upper TopN cuts its k after the filter). When it is disabled, keep the ANN
        // physical plan and accept that evaluating those predicates later may return fewer than k
        // rows. A residual additionally needs index filtered-search support; no residual is a plain
        // top-k.
        const bool must_fallback_for_post_ann_filter =
                config::enable_vector_index_topk_underfill_fallback && post_iterator_filtering;
#ifdef WITH_TENANN
        const bool filtered_search = VectorIndexReaderFactory::supports_efficient_filtered_search();
#else
        const bool filtered_search = false;
#endif
        if (must_fallback_for_post_ann_filter || (!opts.pred_tree.empty() && !filtered_search)) {
            if (_refine_distance) {
                // Refine recomputes the exact distance above the scan, so its exact path is reading every row
                // without the index, as when the .vi is missing.
                _use_vector_index = false;
                _ann_reader.reset();
                _pending_load.reset();
                return FieldPtr();
            }
            return _setup_brute_force_fallback(segment, *tablet_index_meta, read_schema);
        }
    }

    return FieldPtr();
}

// Narrows `scan_range` to the residual survivors and drops the fully evaluated tree, so the read
// loop neither reads nor re-evaluates rows the residual already rejected. Returns the survivor
// bitmap for the PRE gates.
StatusOr<roaring::Roaring> VectorIndexEvaluator::_narrow_scan_range_by_residual(SparseRange<>& scan_range,
                                                                                PredicateTree& pred_tree,
                                                                                const ResidualEvaluator& residual,
                                                                                OlapReaderStatistics* stats) {
    ASSIGN_OR_RETURN(auto matched, residual(range2roaring(scan_range)));
    const size_t prev_span = scan_range.span_size();
    scan_range = roaring2range(matched);
    stats->rows_vector_index_filtered += (prev_span - scan_range.span_size());
    // Every surviving row already passed the whole tree. (Predicates are owned at the reader level.)
    pred_tree = PredicateTree();
    return matched;
}

bool VectorIndexEvaluator::take_delete_vector(const roaring::Roaring* deleted) {
#ifdef WITH_TENANN
    // Only a search of this segment's own index replaces scan_range with its result; brute force and refine
    // without an index read every row of scan_range.
    if (!_use_vector_index || _use_brute_force || (_ann_reader == nullptr && _pending_load == nullptr)) {
        return false;
    }
    _deferred_deletes = deleted;
    return true;
#else
    return false;
#endif
}

Status VectorIndexEvaluator::evaluate(const Segment& segment, SparseRange<>& scan_range, PredicateTree& pred_tree,
                                      bool scan_range_filtered, const ResidualEvaluator& residual,
                                      const ColumnIteratorSupplier& column_supplier, OlapReaderStatistics* stats) {
    // The delete vector SegmentIterator handed over instead of applying it to scan_range. The search filter and
    // the candidates drop its rows; scan_range keeps them until the search result replaces it.
    // Taken here so no early return leaves it behind for a later scan.
    const roaring::Roaring* deleted = std::exchange(_deferred_deletes, nullptr);
    DCHECK(deleted == nullptr || (_use_vector_index && !_use_brute_force));
    // Brute pre-narrowing: resolve the residual into an exact bitmap first, so the read loop only
    // touches surviving rows (the embedding column is wide). Outside the TenANN guard: the brute
    // fallback exists in non-TenANN builds too.
    if (_use_brute_force && !pred_tree.empty()) {
        SCOPED_RAW_TIMER(&stats->get_row_ranges_by_vector_index_timer);
        return _narrow_scan_range_by_residual(scan_range, pred_tree, residual, stats).status();
    }
#ifdef WITH_TENANN
    if (!_use_vector_index) {
        return Status::OK();
    }
    RETURN_IF(scan_range.empty(), Status::OK());

    SCOPED_RAW_TIMER(&stats->get_row_ranges_by_vector_index_timer);

    // PRE: evaluate the whole predicate tree into an exact bitmap and narrow scan_range before the
    // search (k unchanged).
    roaring::Roaring matched;
    uint64_t matched_cardinality = 0;
    bool pre_narrowed = false;
    if (deleted != nullptr) {
        // The live rows: scan_range, a few ranges not cut up by the deletes, minus the delete vector, container by
        // container. A residual runs over them only, as when the delete vector narrowed scan_range first.
        matched = range2roaring(scan_range);
        matched -= *deleted;
        const uint64_t live_rows = matched.cardinality();
        stats->rows_del_vec_filtered += scan_range.span_size() - live_rows;
        if (!pred_tree.empty()) {
            ASSIGN_OR_RETURN(matched, residual(matched));
            pred_tree = PredicateTree();
        }
        matched_cardinality = matched.cardinality();
        stats->rows_vector_index_filtered += live_rows - matched_cardinality;
        if (matched_cardinality == 0) {
            scan_range = SparseRange<>();
            return Status::OK();
        }
        pre_narrowed = true;
    } else if (!pred_tree.empty()) {
        ASSIGN_OR_RETURN(auto matched_tmp, _narrow_scan_range_by_residual(scan_range, pred_tree, residual, stats));
        matched = std::move(matched_tmp);
        matched_cardinality = matched.cardinality();
        RETURN_IF(scan_range.empty(), Status::OK());
        pre_narrowed = true;
    } else if (scan_range_filtered) {
        // Deletes already folded into scan_range, or the inverted index already narrowed scan_range to the
        // rows its erased predicates select. Treat the range as pre-narrowed so the short-circuit / count
        // gates still guard a filtered-HNSW under-return on a small or sparse candidate set. (With a
        // residual, the branch above already ran over the narrowed range.)
        matched = range2roaring(scan_range);
        matched_cardinality = matched.cardinality();
        pre_narrowed = true;
    } else {
        // Only the search filter below needs the candidates; the gates stay off.
        matched = range2roaring(scan_range);
        matched_cardinality = matched.cardinality();
    }

    // Short-circuit (PRE only): score candidates exactly when the search cannot pay for itself --
    // cardinality <= k, or sparse vs the whole graph (a filtered HNSW walk would be slow and likely
    // under-return). Both paths are exact, top-k and range search alike. Refine needs it too: refine only
    // re-ranks the rows the scan returns, so it cannot bring back rows a filtered search missed.
    if (pre_narrowed) {
        const double ratio = config::vector_index_brute_selectivity_threshold;
        if (matched_cardinality <= static_cast<uint64_t>(_k) ||
            (ratio > 0 && matched_cardinality <= static_cast<uint64_t>(ratio * segment.num_rows()))) {
            return _exact_search_over_candidates(segment, matched, scan_range, column_supplier);
        }
    }

    // The search needs the index: read it if init() left it unread.
    if (_ann_reader == nullptr) {
        bool loaded = false;
        if (_pending_load != nullptr) {
            ASSIGN_OR_RETURN(loaded, _load_pending_index(stats));
        }
        if (!loaded) {
            // The .vi is incomplete or marks a segment without an index, or the wait for another query reading it
            // timed out: score the candidates exactly, as brute force would. The candidates exclude deleted rows.
            if (!pre_narrowed) {
                matched = range2roaring(scan_range);
            }
            return _exact_search_over_candidates(segment, matched, scan_range, column_supplier);
        }
    }

    int search_k = _k;

    Status st;
    std::map<rowid_t, float> id2distance_map;
    std::vector<int64_t> result_ids;
    std::vector<float> result_distances;
    std::vector<int64_t> filtered_result_ids;
    // Probes the candidates in place: the residual's result, or the live rows of scan_range.
    DelIdFilter del_id_filter(&matched);
    const tenann::PrimitiveSeqView query_view{.data = reinterpret_cast<const uint8_t*>(_option->query_vector.data()),
                                              .size = static_cast<uint32_t>(_option->query_vector.size()),
                                              .elem_type = tenann::PrimitiveType::kFloatType};

    {
        SCOPED_RAW_TIMER(&stats->vector_search_timer);
        if (_has_vector_range) {
            st = _ann_reader->range_search(query_view, search_k, &result_ids, &result_distances, &del_id_filter,
                                           static_cast<float>(_vector_range), _result_order);
        } else {
            result_ids.resize(search_k);
            result_distances.resize(search_k);
            st = _ann_reader->search(query_view, search_k, (result_ids.data()),
                                     reinterpret_cast<uint8_t*>(result_distances.data()), &del_id_filter);
        }
    }

    if (!st.ok()) {
        LOG(WARNING) << "Vector index search failed: " << st.to_string();
        return Status::InternalError(st.to_string());
    }
    SCOPED_RAW_TIMER(&stats->process_vector_distance_and_id_timer);

    for (size_t i = 0; i < result_ids.size() && result_ids[i] != -1; i++) {
        id2distance_map[result_ids[i]] = result_distances[i];
    }

    // Count gate: a filtered HNSW search can under-return on scattered survivors (graph reachability).
    // If it returned fewer than the bitmap could supply, rescan the candidates exactly. Top-k only --
    // under a radius, returning fewer rows is legitimate.
    if (pre_narrowed && !_has_vector_range && config::enable_vector_index_topk_underfill_fallback) {
        const size_t found = id2distance_map.size();
        const size_t want = std::min(static_cast<size_t>(search_k), static_cast<size_t>(matched_cardinality));
        if (found < want) {
            return _exact_search_over_candidates(segment, matched, scan_range, column_supplier);
        }
    }

    SparseRange r;
    RETURN_IF_ERROR(get_row_ranges_by_row_ids(&result_ids, &r));

    // Count against the candidates: with a deferred delete vector scan_range still holds the deleted rows.
    scan_range = scan_range.intersection(r);
    stats->rows_vector_index_filtered += matched_cardinality - scan_range.span_size();

    SparseRangeIterator range_iter = scan_range.new_iterator();
    size_t to_read = scan_range.span_size();
    while (range_iter.has_more()) {
        Range r = range_iter.next(to_read);
        for (uint32_t i = r.begin(); i < r.end(); i++) {
            filtered_result_ids.emplace_back(i);
        }
    }

    _id2distance_map.reserve(filtered_result_ids.size());
    for (size_t i = 0; i < filtered_result_ids.size(); i++) {
        _id2distance_map[static_cast<rowid_t>(filtered_result_ids[i])] = id2distance_map[filtered_result_ids[i]];
    }
    return Status::OK();
#else
    return Status::OK();
#endif
}

FieldPtr VectorIndexEvaluator::_make_field(size_t i) const {
    return std::make_shared<Field>(i, _vector_distance_column_name, get_type_info(TYPE_FLOAT), false);
}

Status VectorIndexEvaluator::append_distance_column(Chunk* chunk, const Chunk* dict_chunk,
                                                    std::vector<rowid_t>* rowid) {
    if (_use_vector_index && !_refine_distance) {
        DCHECK(rowid != nullptr);
        FloatColumn::MutablePtr distance_column = FloatColumn::create();
        std::vector<rowid_t> rowids;
        for (const auto& rid : *rowid) {
            auto it = _id2distance_map.find(rid);
            if (LIKELY(it != _id2distance_map.end())) {
                rowids.emplace_back(it->first);
            } else {
                DCHECK(false) << "not found row id:" << rid << " in distance map";
                return Status::InternalError(fmt::format("not found row id:{} in distance map", rid));
            }
        }
        for (const auto& vrid : rowids) {
            distance_column->append(_id2distance_map[vrid]);
        }

        // TODO: plan vector column in FE Planner
        // The distance column reuses vector_column_id as its column id because the FE does not yet
        // allocate a distinct one. The scan loop `do { _do_get_next(chunk); } while (chunk->num_rows()
        // == 0)` re-invokes _do_get_next on the same chunk whenever a batch is fully filtered (e.g. the
        // vector_range predicate dropped every row), and Chunk::reset() keeps the appended column in
        // _cid_to_index. append_or_update_column tolerates that by updating the distance column in place
        // instead of appending a duplicate.
        chunk->append_or_update_column(std::move(distance_column), _make_field(_vector_column_id), _vector_slot_id);
    } else if (_use_brute_force) {
        // Brute-force fallback: compute distances from the raw vector column. It lives in `chunk` when
        // FE kept it (swapped in by _build_final_chunk), or in _dict_chunk when FE pruned it and init()
        // had the read add it to the read schema (the delete-pred filter keeps it row-aligned).
        // resolve_brute_force_vector_column picks the right one; the distance is appended to `chunk`,
        // which always holds the planner-allocated slot.
        auto vec_col_id = _vector_data_column_id;
        ASSIGN_OR_RETURN(ColumnPtr vector_column, resolve_brute_force_vector_column(chunk, dict_chunk, vec_col_id));
        DCHECK_EQ(vector_column->size(), chunk->num_rows())
                << "brute-force vector column row count must match chunk; row alignment was lost";
        if (UNLIKELY(vector_column->size() != chunk->num_rows())) {
            return Status::InternalError("brute-force vector column row count does not match chunk row count");
        }
        // append_or_update_column tolerates the scan loop re-emitting the distance column onto a reused
        // chunk (see the ANN path above).
        chunk->append_or_update_column(_brute_force_distance_column(vector_column.get()),
                                       _make_field(_vector_column_id), _vector_slot_id);

        // Apply vector_range filter before removing columns, so slot_id mapping is intact
        double vr = _vector_range;
        if (_has_vector_range && chunk->num_rows() > 0) {
            auto dist_col = chunk->get_column_by_slot_id(_vector_slot_id);
            const auto* distances = down_cast<const FloatColumn*>(dist_col.get());
            const float* dist_data = distances->get_data().data();
            size_t num = chunk->num_rows();
            // result_order: 0 = ASC, 1 = DESC (matches FE VectorSearchOptions
            // and tenann::AnnSearcher::ResultOrder convention).
            bool ascending = (_result_order == 0);
            Buffer<uint8_t> selection(num);
            for (size_t i = 0; i < num; i++) {
                selection[i] = within_vector_range(dist_data[i], static_cast<float>(vr), ascending);
            }
            chunk->filter_range(selection, 0, num);
            if (rowid != nullptr) {
                auto new_sz = ColumnHelper::filter_range<uint32_t>(selection, rowid->data(), 0, num);
                rowid->resize(new_sz);
            }
        }

        // Remove the vector data column if we added it (it was pruned by FE)
        if (_added_vector_data_column && chunk->is_cid_exist(vec_col_id)) {
            auto idx = chunk->get_column_id_to_index_map().at(vec_col_id);
            chunk->remove_column_by_index(idx);
        }
    }
    return Status::OK();
}

FloatColumn::MutablePtr VectorIndexEvaluator::_brute_force_distance_column(const Column* vector_column) const {
    const auto& query_vec = _option->query_vector;
    const size_t dim = query_vec.size();
    const size_t num_rows = vector_column->size();

    const VectorMetricType metric_type = _metric_type;
    const bool is_cosine_similarity = metric_type == VectorMetricType::kCosineSimilarity;
    const bool is_inner_product = metric_type == VectorMetricType::kInnerProduct;

    // Unwrap NullableColumn if needed
    const Column* data_col = vector_column;
    const uint8_t* null_data = nullptr;
    if (vector_column->is_nullable()) {
        const auto* nullable = down_cast<const NullableColumn*>(vector_column);
        data_col = nullable->data_column().get();
        if (nullable->has_null()) {
            null_data = nullable->null_column()->raw_data();
        }
    }
    const auto* array_col = down_cast<const ArrayColumn*>(data_col);
    const auto& offsets = array_col->offsets().get_data();
    // elements() may be NullableColumn wrapping FloatColumn. Vector index columns are
    // ARRAY<FLOAT> with a nullable element column at the schema level, but tenann's
    // builder rejects a row with any null element at write time. Defensively, if the
    // elements column actually carries nulls at read time we treat the entire row as
    // null (sentinel distance) rather than reading whatever undefined float lives in
    // the slot.
    const Column* elem_col = &array_col->elements();
    const uint8_t* elem_null_data = nullptr;
    if (elem_col->is_nullable()) {
        const auto* nullable_elem = down_cast<const NullableColumn*>(elem_col);
        if (nullable_elem->has_null()) {
            elem_null_data = nullable_elem->null_column()->raw_data();
        }
        elem_col = nullable_elem->data_column().get();
    }
    const auto* float_col = down_cast<const FloatColumn*>(elem_col);
    const float* elements_data = float_col->get_data().data();

    FloatColumn::MutablePtr distance_column = FloatColumn::create();
    distance_column->reserve(num_rows);

    // Pre-compute the query-vector norm once: it is constant across all rows and
    // brute-force scans can sweep many rows. (cosine path only.)
    float query_norm = 0.0f;
    if (is_cosine_similarity) {
        for (size_t j = 0; j < dim; j++) {
            query_norm += query_vec[j] * query_vec[j];
        }
        query_norm = std::sqrt(query_norm);
    }

    const float sentinel = is_cosine_similarity ? -1.0f
                                                : (is_inner_product ? std::numeric_limits<float>::lowest()
                                                                    : std::numeric_limits<float>::max());
    for (size_t i = 0; i < num_rows; i++) {
        if (null_data && null_data[i]) {
            // Null vector: use max distance / min similarity as sentinel
            distance_column->append(sentinel);
            continue;
        }
        const size_t row_offset = offsets[i];
        size_t vec_dim = offsets[i + 1] - row_offset;
        // If any element of this row's array is null, treat the whole vector as null.
        if (elem_null_data != nullptr) {
            bool has_null_elem = false;
            for (size_t j = 0; j < vec_dim; j++) {
                if (elem_null_data[row_offset + j]) {
                    has_null_elem = true;
                    break;
                }
            }
            if (has_null_elem) {
                distance_column->append(sentinel);
                continue;
            }
        }
        const float* vec = elements_data + row_offset;
        // tenann's index build validates dim equality at write time, so a row
        // here with a different dim would point to corruption or a schema/index
        // mismatch. Truncate to the shorter side and warn rather than crash.
        if (vec_dim != dim) {
            LOG_EVERY_N(WARNING, 1024) << "brute-force vector fallback: row " << i << " dim=" << vec_dim
                                       << " differs from query dim " << dim << " in segment " << _segment_file_name;
        }
        size_t calc_dim = std::min(dim, vec_dim);

        if (is_cosine_similarity) {
            // cosine_similarity = dot(q, v) / (|q| * |v|)
            float dot = 0, norm_v = 0;
            for (size_t j = 0; j < calc_dim; j++) {
                dot += query_vec[j] * vec[j];
                norm_v += vec[j] * vec[j];
            }
            float denom = query_norm * std::sqrt(norm_v);
            float sim = denom > 0 ? dot / denom : 0.0f;
            // Non-finite (NaN/Inf from Inf inputs) would break the top-k heap's ordering (NaN compares
            // false both ways), so map it to the sentinel -- ranked worst, like a null vector.
            distance_column->append(std::isfinite(sim) ? sim : sentinel);
        } else if (is_inner_product) {
            float score = 0;
            for (size_t j = 0; j < calc_dim; j++) {
                score += query_vec[j] * vec[j];
            }
            distance_column->append(std::isfinite(score) ? score : sentinel);
        } else {
            // l2_distance = sum((q[j] - v[j])^2)
            float dist = 0;
            for (size_t j = 0; j < calc_dim; j++) {
                float diff = query_vec[j] - vec[j];
                dist += diff * diff;
            }
            distance_column->append(std::isfinite(dist) ? dist : sentinel);
        }
    }

    return distance_column;
}

// Exact distance rescan over a candidate bitmap. Reached only when the HNSW filtered search returned
// fewer survivors than the exact pre-filter bitmap could supply (selective + scattered residual, where
// graph reachability misses candidates). The candidate set is small here, so reading the embedding
// column for just those rows and computing exact distances is cheap and restores completeness.
Status VectorIndexEvaluator::_exact_search_over_candidates(const Segment& segment, const roaring::Roaring& candidates,
                                                           SparseRange<>& scan_range,
                                                           const ColumnIteratorSupplier& column_supplier) {
    // Locate the embedding column from the segment's vector index metadata.
    int32_t vec_ucid = -1;
    for (const auto& index : *segment.tablet_schema().indexes()) {
        if (index.index_type() == VECTOR && !index.col_unique_ids().empty()) {
            vec_ucid = index.col_unique_ids()[0];
            break;
        }
    }
    if (vec_ucid < 0) {
        return Status::InternalError("exact vector rescan: no vector index column in segment metadata");
    }
    int32_t col_idx = segment.tablet_schema().field_index(vec_ucid);
    if (col_idx < 0) {
        return Status::InternalError("exact vector rescan: vector column not found in tablet schema");
    }
    const ColumnId vec_cid = static_cast<ColumnId>(col_idx);

    // PRE does not add the embedding column to the read schema, so its iterator is created on demand.
    ASSIGN_OR_RETURN(ColumnIterator * vec_iter, column_supplier(vec_cid, vec_ucid));

    const auto& tcol = segment.tablet_schema().column(vec_cid);
    auto field = std::make_shared<Field>(StorageSchemaHelper::convert_field(vec_cid, tcol));

    _id2distance_map.clear();
    // Enforce the range-query radius here: the FE folded the distance conjunct out of the scan
    // predicate, so nothing downstream re-checks it. Same convention as the brute read path
    // (ascending keeps d <= range, descending keeps d >= range).
    const bool has_range = _has_vector_range;
    const auto range = static_cast<float>(_vector_range);
    const bool ascending = _result_order == 0;

    // Top-k mode keeps only the k best rows (bounded heap), matching the HNSW path's per-segment contract
    // -- the upper TopN merges into the global top-k. Keeping every candidate would size _id2distance_map
    // and scan_range to the whole live set (a memory cliff on a large delete-narrowed rescan). Range
    // search cannot bound to k: it returns every row within the radius.
    struct Cand {
        float dist;
        rowid_t rid;
    };
    // Heap top is the WORST kept row (evicted first): the largest distance when ascending (smaller is
    // nearer), the smallest when descending (larger is nearer).
    auto worse_on_top = [ascending](const Cand& a, const Cand& b) {
        return ascending ? (a.dist < b.dist) : (a.dist > b.dist);
    };
    std::priority_queue<Cand, std::vector<Cand>, decltype(worse_on_top)> topk(worse_on_top);
    const size_t k = static_cast<size_t>(_k);

    roaring::Roaring survivors;
    SparseRange<> rows = roaring2range(candidates);
    for (auto it = rows.new_iterator(); it.has_more();) {
        Range<> r = it.next(4096);
        MutableColumnPtr col = ChunkFactory::column_from_field(*field);
        RETURN_IF_ERROR(vec_iter->seek_to_ordinal(r.begin()));
        // Array row ordinals are rowid_t, but their flattened element ordinals are 64-bit and can
        // exceed UINT32_MAX. Do not wrap this contiguous row range in SparseRange<rowid_t>: the Array
        // iterator would truncate the element range before passing it to the element iterator.
        size_t rows_to_read = r.span_size();
        RETURN_IF_ERROR(vec_iter->next_batch(&rows_to_read, col.get()));
        DCHECK_EQ(rows_to_read, r.span_size());
        auto dist = _brute_force_distance_column(col.get());
        const auto& dvals = dist->get_data();
        const uint32_t bn = r.end() - r.begin();
        for (uint32_t i = 0; i < bn; i++) {
            const float d = dvals[i];
            const rowid_t rid = r.begin() + i;
            if (has_range) {
                if (!within_vector_range(d, range, ascending)) {
                    continue;
                }
                _id2distance_map[rid] = d;
                survivors.add(rid);
            } else if (k > 0) {
                topk.push(Cand{d, rid});
                if (topk.size() > k) {
                    topk.pop();
                }
            }
        }
    }
    if (!has_range) {
        while (!topk.empty()) {
            const Cand& c = topk.top();
            _id2distance_map[c.rid] = c.dist;
            survivors.add(c.rid);
            topk.pop();
        }
    }
    scan_range = roaring2range(survivors);
    return Status::OK();
}

} // namespace starrocks
