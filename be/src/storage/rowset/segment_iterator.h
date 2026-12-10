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
#include <memory>
#include <optional>
#include <roaring/roaring.hh>
#include <vector>

#include "common/statusor.h"
#include "storage/olap_common.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/range.h"

namespace starrocks {
class Segment;
class SeekRange;

class ColumnIterator;
class ColumnPredicate;
class DisjunctivePredicates;
class PredicateTree;
class Schema;
class SegmentReadOptions;
struct LakeIOOptions;
struct OlapReaderStatistics;

ChunkIteratorPtr new_segment_iterator(const std::shared_ptr<Segment>& segment, const Schema& schema,
                                      const SegmentReadOptions& options);
// Returns a per-scan iterator backed by |reusable_slot|. Closing the returned
// iterator does not close |reusable_slot|; the slot owner must close it.
StatusOr<ChunkIteratorPtr> new_reusable_segment_iterator(const std::shared_ptr<Segment>& segment,
                                                         const Schema& iterator_schema, const Schema& output_schema,
                                                         const SegmentReadOptions& options,
                                                         ChunkIteratorPtr* reusable_slot);
// Adds to its stats what a segment iterator (a reusable slot) has read since the last flush; a no-op for any
// other iterator.
void flush_segment_iterator_io_stats(ChunkIterator* iter);
StatusOr<SparseRange<>> get_prepared_pruned_row_ranges(const std::shared_ptr<Segment>& segment, const Schema& schema,
                                                       const SegmentReadOptions& options);

// Build a block-aligned rowid range from key-space SeekRanges. The segment's
// short-key index must be loaded before calling this when |ranges| is non-empty.
StatusOr<SparseRange<>> block_aligned_rowid_range_from_seek_ranges(Segment* segment,
                                                                   const std::vector<SeekRange>& ranges);

// Resolve key-space SeekRanges to corresponding rowid ranges within |segment|.
// This wraps SegmentIterator's lookup machinery so callers outside the scan
// path can precompute rowid windows and reuse them later.
// Each result is std::nullopt when the corresponding range is empty on this segment.
// If |stats| is not null, the reads made to resolve the ranges are added to it.
// Optional scan controls preserve the caller's page-cache policy and cancellation.
StatusOr<std::vector<std::optional<Range<rowid_t>>>> segment_seek_ranges_to_rowid_ranges(
        const std::shared_ptr<Segment>& segment, const std::vector<SeekRange>& ranges,
        const LakeIOOptions& lake_io_opts, OlapReaderStatistics* stats = nullptr, bool use_page_cache = false,
        const std::atomic<bool>* is_cancelled = nullptr);
// Convenience wrapper for a single SeekRange.
StatusOr<std::optional<Range<rowid_t>>> segment_seek_range_to_rowid_range(const std::shared_ptr<Segment>& segment,
                                                                          const SeekRange& range,
                                                                          const LakeIOOptions& lake_io_opts);

// Picks the raw embedding column for brute-force vector distance computation. The column may
// live in the output `chunk` (FE kept it eager) or in `dict_chunk` (FE pruned v from the
// output schema; the BE re-added it to its read schema in _setup_brute_force_fallback so the
// column is read internally but never propagated up). Returns InternalError if it appears in
// neither — without this guard, Chunk::get_column_by_id would default-insert into the cid
// index and return _columns[0], which the brute-force kernel would then downcast to
// ArrayColumn and corrupt memory.
StatusOr<ColumnPtr> resolve_brute_force_vector_column(const Chunk* chunk, const Chunk* dict_chunk, ColumnId vec_col_id);

// Evaluate the WHOLE `pred_tree` (AND / OR / compound / expr) over the rows in `candidate` by
// reading the predicate columns, returning the matching subset as an exact row bitmap. Declared
// here so it can be unit-tested directly, like resolve_brute_force_vector_column above.
//
//   schema                   supplies the Field (field->id() == ColumnId) per predicate column.
//   column_iterators_by_cid  positioned readers indexed by ColumnId; non-predicate entries may be
//                            null. A predicate column missing from either is an InternalError --
//                            silently skipping it would widen the bitmap.
//   fallback_rowids          optional; filled per batch with the batch's segment rowids, for
//                            predicates that resolve chunk rows back to rowids (the inverted-index
//                            fallback for a MATCH inside an OR).
//   dict_code_candidates_by_cid
//                            optional; flags columns whose predicates the ColumnPredicateRewriter
//                            rewrote into dict codes. A flagged, all-page-dict-encoded column is
//                            read as codes (DictCodeColumnIterator + code-typed field) so the
//                            rewritten predicates evaluate against matching values.
//
// Reads in <= 4096-row batches and seeks every batch, so prior iterator positions do not matter.
StatusOr<roaring::Roaring> evaluate_pred_tree_to_bitmap(
        const PredicateTree& pred_tree, const Schema& schema,
        const std::vector<std::unique_ptr<ColumnIterator>>& column_iterators_by_cid,
        std::vector<rowid_t>* fallback_rowids, const roaring::Roaring& candidate,
        const std::vector<uint8_t>* dict_code_candidates_by_cid = nullptr);

// Evaluate the tablet's delete predicates over `candidate`, returning the SURVIVORS (rows NOT deleted).
// A caller that truncates candidates by rank (ANN top-k, BM25 WAND) must pre-apply deletes here; the read
// loop otherwise applies them only per-chunk afterwards, letting a deleted row steal a top-k slot so the
// LIMIT under-returns. Declared here for direct unit testing. An unreadable delete column is an error.
StatusOr<roaring::Roaring> evaluate_delete_survivors_to_bitmap(
        const DisjunctivePredicates& delete_predicates, const Schema& schema,
        const std::vector<std::unique_ptr<ColumnIterator>>& column_iterators_by_cid, const roaring::Roaring& candidate);

// Sorting key of a predicate column when predicate late materialization reorders the columns: the evaluate time
// per filtered-out row, evaluate_ns / (1 - selectivity). Lower goes first. A cheap predicate that filters a bit less
// thus goes before an expensive one that filters a bit more, since the first column is evaluated on every row.
// A predicate that filters nothing goes last.
double predicate_column_order_score(double evaluate_ns, double selectivity);

} // namespace starrocks
