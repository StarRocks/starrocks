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

#include <functional>
#include <roaring/roaring.hh>
#include <unordered_set>
#include <vector>

#include "common/column_id.h"
#include "common/status.h"
#include "common/statusor.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks {

class ColumnPredicate;
class InvertedIndexIterator;
class ObjectPool;
class PredicateTree;
class Schema;

// Filters a segment's scan range by the inverted indexes of the predicate columns, and drops the predicates the
// indexes answered so that the read loop neither evaluates them nor reads the columns only they needed.
class InvertedIndexEvaluator {
public:
    // Opens the inverted index iterator of a column in the segment for the predicates on it, nullptr when it has none;
    // the evaluator owns it.
    using InvertedIndexIteratorSupplier = std::function<StatusOr<InvertedIndexIterator*>(
            ColumnId cid, const std::vector<const ColumnPredicate*>& predicates)>;

    // The OR-MATCH fallback predicates are allocated in `pool`, which must outlive the predicate tree holding them.
    InvertedIndexEvaluator(const Schema& schema, ObjectPool* pool) : _schema(schema), _pool(pool) {}
    ~InvertedIndexEvaluator() { close(); }

    InvertedIndexEvaluator(const InvertedIndexEvaluator&) = delete;
    InvertedIndexEvaluator& operator=(const InvertedIndexEvaluator&) = delete;

    // Opens an iterator for each column of `pred_tree`; the index bitmaps are over the segment's `num_rows` rows.
    Status init(const PredicateTree& pred_tree, uint32_t num_rows, InvertedIndexIteratorSupplier&& supplier);

    // Narrows `scan_range` by the indexes and drops the predicates they answered from `pred_tree`.
    Status evaluate(SparseRange<>& scan_range, PredicateTree& pred_tree);

    // Also used when a prepared scan range already accounts for the predicates.
    static void erase_column_predicates(PredicateTree& pred_tree,
                                        const std::unordered_set<const ColumnPredicate*>& erased_preds);

    // Releases the iterators and forgets what init() and evaluate() left behind.
    void close();

    bool has_inverted_index() const { return _has_inverted_index; }

    // Whether evaluate() dropped a predicate from the tree: the scan range alone then says which rows it selects.
    bool resolved_predicates() const { return _resolved_predicates; }

    // Columns whose predicates the indexes all answered: the read may skip them unless they are output.
    const std::unordered_set<ColumnId>& prunable_columns() const { return _prunable_columns; }

    // Where the fallback predicates look up the segment rowid of each chunk row, filled by the read loop; nullptr
    // when the predicate tree holds no fallback predicate.
    std::vector<rowid_t>* fallback_rowids() { return _has_fallback_predicates ? &_fallback_rowids : nullptr; }

private:
    Status _apply_to_or_predicates(PredicateTree& pred_tree, roaring::Roaring* row_bitmap);
    Status _apply_to_immediate_predicates(PredicateTree& pred_tree, roaring::Roaring* row_bitmap);
    void _add_prunable_columns(const PredicateTree& pred_tree, const std::unordered_set<ColumnId>& erased_cids);

    const Schema& _schema;
    ObjectPool* _pool;
    uint32_t _num_rows = 0;
    // Indexed by column id; nullptr for a column without an index.
    std::vector<InvertedIndexIterator*> _iterators;
    std::unordered_set<ColumnId> _prunable_columns;
    // The fallback predicates hold its address, so it is refilled but never replaced.
    std::vector<rowid_t> _fallback_rowids;
    bool _has_inverted_index = false;
    bool _has_fallback_predicates = false;
    bool _resolved_predicates = false;
};

} // namespace starrocks
