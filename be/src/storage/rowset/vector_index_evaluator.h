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
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <roaring/roaring.hh>
#include <string>
#include <unordered_map>
#include <vector>

#include "column/fixed_length_column.h"
#include "column/vectorized_fwd.h"
#include "common/column_id.h"
#include "common/global_types.h"
#include "common/status.h"
#include "common/statusor.h"
#include "storage/delta_column_group.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

class Chunk;
class Column;
class ColumnIterator;
class PredicateTree;
class Schema;
class Segment;
class TabletIndex;
class VectorIndexReader;
struct VectorIndexPendingLoad;
struct FileInfo;
struct OlapReaderStatistics;
class SegmentReadOptions;
struct VectorSearchOption;

enum class VectorMetricType {
    kL2Distance,
    kCosineSimilarity,
    kInnerProduct,
};

// Picks the raw embedding column for brute-force vector distance computation. The column may
// live in the output `chunk` (FE kept it eager) or in `dict_chunk` (FE pruned v from the
// output schema; the BE re-added it to its read schema in VectorIndexEvaluator::init so the
// column is read internally but never propagated up). Returns InternalError if it appears in
// neither — without this guard, Chunk::get_column_by_id would default-insert into the cid
// index and return _columns[0], which the brute-force kernel would then downcast to
// ArrayColumn and corrupt memory.
StatusOr<ColumnPtr> resolve_brute_force_vector_column(const Chunk* chunk, const Chunk* dict_chunk, ColumnId vec_col_id);

// Answers a vector search over one segment: probes its vector index (or falls back to brute force), narrows the scan
// range to the rows to return, and produces their distance column while the segment is read.
class VectorIndexEvaluator {
public:
    // Evaluates the residual predicate tree over `candidate` by reading its columns; returns the matching rows.
    using ResidualEvaluator = std::function<StatusOr<roaring::Roaring>(const roaring::Roaring& candidate)>;
    // Returns the iterator of a column the read schema may not hold, creating it on first use.
    using ColumnIteratorSupplier = std::function<StatusOr<ColumnIterator*>(ColumnId cid, ColumnUID uid)>;

    explicit VectorIndexEvaluator(std::shared_ptr<const VectorSearchOption> option);
    ~VectorIndexEvaluator();

    VectorIndexEvaluator(const VectorIndexEvaluator&) = delete;
    VectorIndexEvaluator& operator=(const VectorIndexEvaluator&) = delete;

    // Probes the segment's vector index, or routes the search to brute force when the index is unusable or cannot
    // serve the query. Returns the embedding column the read must add to `read_schema` for brute force, or nullptr.
    // `post_iterator_filtering` is whether rows the iterator emits can still be dropped above it.
    StatusOr<FieldPtr> init(const Segment& segment, const SegmentReadOptions& opts, const DeltaColumnGroupList& dcgs,
                            const Schema& read_schema, bool post_iterator_filtering);

    // Narrows `scan_range` to the rows the search returns and records their distances. A residual left in
    // `pred_tree` is folded into the candidates first and the tree is cleared. An uncached index is loaded only
    // after the candidate gates decide an ANN search is needed. `scan_range_filtered` is whether
    // filters no longer in `pred_tree` (delete predicates, or predicates an index answered) already narrowed the range.
    // `stats` is taken per call: the reader may swap it between creating the iterator and reading.
    Status evaluate(const Segment& segment, SparseRange<>& scan_range, PredicateTree& pred_tree,
                    bool scan_range_filtered, const ResidualEvaluator& residual,
                    const ColumnIteratorSupplier& column_supplier, OlapReaderStatistics* stats);

    // Appends the distance column to `chunk`, whose rows are at `rowids`. On the brute-force path it also drops the
    // rows outside the vector range and the embedding column the read added.
    Status append_distance_column(Chunk* chunk, const Chunk* dict_chunk, std::vector<rowid_t>* rowids);

    // When this segment is answered by its own index search, takes the delete vector instead of the caller applying
    // it to the scan range: the search filter and the candidates drop its rows, and the search result replaces the
    // scan range, so the live rows never become ranges. Returns false when the caller must apply it (brute force or
    // no usable index). |deleted| must outlive evaluate().
    bool take_delete_vector(const roaring::Roaring* deleted);

    // Forgets the distances of the previous scan before a reused iterator scans again.
    void reset_for_reuse() {
        _id2distance_map.clear();
        _deferred_deletes = nullptr;
    }

    // Whether the read loop must capture each row's rowid to look up its distance.
    bool need_rowids() const { return _use_vector_index && !_refine_distance; }
    // Whether the read adds columns that late materialization cannot account for.
    bool forces_eager_read() const { return need_rowids() || _use_brute_force; }
    // The embedding column the brute-force path reads, if it is active.
    std::optional<ColumnId> brute_force_column() const {
        return _use_brute_force ? std::optional<ColumnId>(_vector_data_column_id) : std::nullopt;
    }

private:
    Status _probe_index_file(const Segment& segment, FileInfo* vi_file,
                                  const std::shared_ptr<TabletIndex>& tablet_index_meta, OlapReaderStatistics* stats);
    // Reads the pending index, or returns false when loading cannot supply it.
    StatusOr<bool> _load_pending_index(OlapReaderStatistics* stats);
    StatusOr<FieldPtr> _setup_brute_force_fallback(const Segment& segment, const TabletIndex& index,
                                                   const Schema& read_schema);
    StatusOr<roaring::Roaring> _narrow_scan_range_by_residual(SparseRange<>& scan_range, PredicateTree& pred_tree,
                                                              const ResidualEvaluator& residual,
                                                              OlapReaderStatistics* stats);
    Status _exact_search_over_candidates(const Segment& segment, const roaring::Roaring& candidates,
                                         SparseRange<>& scan_range, const ColumnIteratorSupplier& column_supplier);
    // Maps an ARRAY<FLOAT> vector column to a per-row distance column (sentinel for null/dim-mismatch).
    FloatColumn::MutablePtr _brute_force_distance_column(const Column* vector_column) const;
    FieldPtr _make_field(size_t i) const;

    // Kept alive for the query vector.
    std::shared_ptr<const VectorSearchOption> _option;
    std::string _segment_file_name;

    int64_t _k = 0;
    bool _use_vector_index = true;
    std::string _vector_distance_column_name;
    int _vector_column_id = -1;
    SlotId _vector_slot_id = -1;
    std::unordered_map<rowid_t, float> _id2distance_map;
    std::map<std::string, std::string> _query_params;
    double _vector_range = -1.0;
    bool _has_vector_range = false;
    int _result_order = 0;
    bool _refine_distance = false;

    // Brute-force fallback (when the .vi is missing or cannot serve the query).
    bool _use_brute_force = false;
    VectorMetricType _metric_type = VectorMetricType::kL2Distance;
    ColumnId _vector_data_column_id = 0;
    int32_t _vector_data_column_uid = -1;
    bool _added_vector_data_column = false; // true if init() asked the read to add the embedding column

    std::shared_ptr<VectorIndexReader> _ann_reader;
    // A usable index left unread until evaluate() needs an ANN search.
    std::shared_ptr<VectorIndexPendingLoad> _pending_load;
    // The delete vector take_delete_vector() handed over, consumed by the next evaluate().
    const roaring::Roaring* _deferred_deletes = nullptr;
};

} // namespace starrocks
