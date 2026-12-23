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

#include "storage/rowset/inverted_index_evaluator.h"

#include <string>
#include <unordered_map>

#include "column/chunk_schema_helper.h"
#include "column/schema.h"
#include "common/overloaded.h"
#include "glog/logging.h"
#include "gutil/casts.h"
#include "gutil/strings/substitute.h"
#include "storage/column_predicate_inverted_index_fallback.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/rowset/or_match_fallback_visitor.h"
#include "storage_primitive/column_expr_predicate.h"
#include "storage_primitive/column_predicate.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"
#include "storage_primitive/roaring2range.h"

namespace starrocks {

namespace {

void erase_column_predicates(PredicateTree& pred_tree, const std::unordered_set<const ColumnPredicate*>& erased_preds) {
    PredicateAndNode new_root;
    PredicateAndNode useless_root;
    pred_tree.release_root().partition_move(
            [&](const auto& node_var) {
                return node_var.visit(overloaded{
                        [&](const PredicateColumnNode& node) { return !erased_preds.contains(node.col_pred()); },
                        [&](const auto&) { return true; },
                });
            },
            &new_root, &useless_root);
    pred_tree = PredicateTree::create(std::move(new_root));
}

} // namespace

void InvertedIndexEvaluator::close() {
    for (auto* iter : _iterators) {
        delete iter;
    }
    _iterators.clear();
    // Filled from the predicates evaluate() erased. A reused scan that skips the inverted-index stage keeps the full
    // predicate tree, so it must not prune those predicates' columns.
    _prunable_columns.clear();
    _has_inverted_index = false;
    _has_fallback_predicates = false;
    _resolved_predicates = false;
}

Status InvertedIndexEvaluator::init(const PredicateTree& pred_tree, uint32_t num_rows,
                                    InvertedIndexIteratorSupplier&& supplier) {
    close();
    _num_rows = num_rows;
    _iterators.resize(ChunkSchemaHelper::max_column_id(_schema) + 1, nullptr);
    for (const auto& [cid, predicates] : pred_tree.get_all_column_predicate_map()) {
        ASSIGN_OR_RETURN(auto* iter, supplier(cid, predicates));
        if (iter != nullptr) {
            _iterators[cid] = iter;
            _has_inverted_index = true;
        }
    }
    return Status::OK();
}

Status InvertedIndexEvaluator::evaluate(SparseRange<>& scan_range, PredicateTree& pred_tree) {
    roaring::Roaring row_bitmap = range2roaring(scan_range);
    RETURN_IF_ERROR(_apply_to_or_predicates(pred_tree, &row_bitmap));
    RETURN_IF_ERROR(_apply_to_immediate_predicates(pred_tree, &row_bitmap));
    DCHECK_LE(row_bitmap.cardinality(), scan_range.span_size());
    scan_range = roaring2range(row_bitmap);

    for (auto* iter : _iterators) {
        if (iter != nullptr) {
            RETURN_IF_ERROR(iter->close());
        }
    }
    return Status::OK();
}

// Narrows `row_bitmap` by the MATCH predicates inside each OR under the root. An OR the index answers exactly is
// dropped; any other keeps its MATCH leaves as fallback predicates reading their pre-loaded bitmaps.
Status InvertedIndexEvaluator::_apply_to_or_predicates(PredicateTree& pred_tree, roaring::Roaring* row_bitmap) {
    // Immediate AND-children of the root keep the normal inverted-index filtering path.
    if (!pred_tree.has_or_predicate()) {
        return Status::OK();
    }

    std::unordered_set<ColumnId> erased_cids;
    auto root = pred_tree.release_root();
    auto& or_children = root.compound_children();
    for (auto it = or_children.begin(); it != or_children.end();) {
        // Load the bitmap of every MATCH in this OR subtree from the inverted index.
        bool child_has_fallback = false;
        OrMatchFallbackVisitor visitor{_iterators, *_pool, &_fallback_rowids, &child_has_fallback, _num_rows};
        RETURN_IF_ERROR(it->visit(visitor));

        // Combine the bitmaps: union for OR, intersection for AND.
        auto result = it->visit(OrMatchIndexEvaluator{});
        if (result.rows.has_value()) {
            *row_bitmap &= *result.rows;
        }
        if (result.exact) {
            // The index answered the whole subtree; no row needs to evaluate it again.
            it->visit(PredicateColumnIdCollector{&erased_cids});
            it = or_children.erase(it);
            _resolved_predicates = true;
            continue;
        }
        // Some leaf needs the column data: evaluate the subtree per row, the MATCH leaves
        // reading their pre-loaded bitmaps.
        _has_fallback_predicates |= child_has_fallback;
        ++it;
    }
    pred_tree = PredicateTree::create(std::move(root));
    _add_prunable_columns(pred_tree, erased_cids);
    return Status::OK();
}

// Narrows `row_bitmap` by each predicate directly under the root its index can answer, and drops the predicates the
// index answers exactly.
Status InvertedIndexEvaluator::_apply_to_immediate_predicates(PredicateTree& pred_tree, roaring::Roaring* row_bitmap) {
    std::unordered_map<ColumnId, ColumnId> cid_2_fid;
    for (int i = 0; i < _schema.num_fields(); i++) {
        cid_2_fid.emplace(_schema.field(i)->id(), i);
    }

    std::unordered_set<const ColumnPredicate*> erased_preds;
    std::unordered_set<ColumnId> erased_cids;
    for (const auto& [cid, pred_list] : pred_tree.get_immediate_column_predicate_map()) {
        InvertedIndexIterator* iter = _iterators[cid];
        if (iter == nullptr) {
            continue;
        }
        const auto it = cid_2_fid.find(cid);
        RETURN_IF(it == cid_2_fid.end(),
                  Status::InternalError(strings::Substitute("No fid can be mapped by cid $0", cid)));
        std::string column_name(_schema.field(it->second)->name());
        for (const ColumnPredicate* pred : pred_list) {
            if (iter->is_untokenized() || pred->type() == PredicateType::kExpr) {
                Status res = pred->seek_inverted_index(column_name, iter, row_bitmap);
                if (res.ok() && pred->type() == PredicateType::kExpr &&
                    !down_cast<const ColumnExprPredicate*>(pred)->is_answered_exactly_by_inverted_index()) {
                    // The index only narrowed the rows to candidates; the predicate checks them row by row.
                } else if (res.ok()) {
                    erased_preds.emplace(pred);
                    erased_cids.emplace(cid);
                } else {
                    LOG(WARNING) << "Failed to seek inverted index for column " << column_name
                                 << ", reason: " << res.detailed_message();
                }
            }
        }
    }
    if (!erased_preds.empty()) {
        erase_column_predicates(pred_tree, erased_preds);
        _resolved_predicates = true;
        _add_prunable_columns(pred_tree, erased_cids);
    }
    return Status::OK();
}

// A column is prunable once the inverted index has answered every predicate on it.
void InvertedIndexEvaluator::_add_prunable_columns(const PredicateTree& pred_tree,
                                                   const std::unordered_set<ColumnId>& erased_cids) {
    for (const ColumnId cid : erased_cids) {
        if (!remaining_predicates_require_column(pred_tree, cid)) {
            _prunable_columns.insert(cid);
        }
    }
}

} // namespace starrocks
