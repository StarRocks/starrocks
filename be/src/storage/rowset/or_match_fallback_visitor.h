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
#include <unordered_set>
#include <vector>

#include "common/object_pool.h"
#include "common/status.h"
#include "gutil/casts.h"
#include "runtime/descriptors.h" // SlotDescriptor::col_name() is called below
#include "storage/column_predicate_inverted_index_fallback.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/olap_common.h"
#include "storage_primitive/column_expr_predicate.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/predicate_tree/predicate_tree.h"

namespace starrocks {

// Walks an OR subtree of a predicate tree and replaces every MATCH-style
// ColumnExprPredicate it finds with an InvertedIndexFallbackPredicate that
// carries the segment-local rowid bitmap pre-loaded from the inverted index.
//
// The bitmap is built through the same ColumnExprPredicate::seek_inverted_index
// path the normal AND filtering uses, so it already is the set of rows for
// which the predicate evaluates TRUE. In particular the negated case
// (NOT (col MATCH x)) has both the matching rows and the NULL rows removed,
// matching SQL three-valued logic (NOT (NULL MATCH x) = NULL, not TRUE). The
// fallback predicate can therefore select rows by plain bitmap membership
// without re-applying the negation.
//
// Lives in a header (rather than as a function-local class) for two reasons:
//   1. C++ forbids member function templates inside function-local classes,
//      and the compound-node overload here is a template on CompoundNodeType.
//   2. Unit tests can construct it directly to exercise the early-return
//      branches without standing up a full SegmentIterator.
//
// The visitor's lifetime is bounded by a single
// InvertedIndexEvaluator::evaluate() call; references it holds (iterators,
// pool, rowid_buffer, has_fallback_predicates) must outlive that call.
struct OrMatchFallbackVisitor {
    const std::vector<InvertedIndexIterator*>& iterators;
    ObjectPool& pool;
    const std::vector<rowid_t>* rowid_buffer;
    bool* has_fallback_predicates;
    uint32_t num_rows; // segment row count; the universe seek_inverted_index filters down from

    Status operator()(PredicateColumnNode& node) const {
        const auto* pred = node.col_pred();
        if (pred->type() != PredicateType::kExpr) {
            return Status::OK();
        }
        const auto* expr_pred = down_cast<const ColumnExprPredicate*>(pred);
        if (!expr_pred->is_match_expr()) {
            return Status::OK();
        }
        InvertedIndexIterator* iter = iterators[pred->column_id()];
        // An index that cannot answer the MATCH exactly leaves it to be evaluated per row; asked first, so that no
        // index is read for it.
        if (iter == nullptr || expr_pred->inverted_index_answer(iter) != InvertedIndexAnswer::kExact) {
            return Status::OK();
        }
        // Seed with the whole segment and let the index narrow it to the
        // rows where the predicate is TRUE (intersecting matches for a plain MATCH,
        // subtracting both matches and NULLs for a negated MATCH).
        roaring::Roaring bitmap;
        bitmap.addRange(0, num_rows);
        std::string col_name(expr_pred->slot_desc()->col_name());
        ASSIGN_OR_RETURN(const InvertedIndexAnswer answer,
                         expr_pred->narrow_by_inverted_index(col_name, iter, &bitmap));
        if (answer != InvertedIndexAnswer::kExact) {
            return Status::OK();
        }
        auto* wrapper = pool.add(new InvertedIndexFallbackPredicate(expr_pred, std::move(bitmap), rowid_buffer));
        node.set_col_pred(wrapper);
        *has_fallback_predicates = true;
        return Status::OK();
    }

    template <CompoundNodeType Type>
    Status operator()(PredicateCompoundNode<Type>& node) const {
        for (auto child : node.children()) {
            RETURN_IF_ERROR(child.visit(*this));
        }
        return Status::OK();
    }
};

// Computes, from the inverted index alone, the set of rows an OR subtree of a
// predicate tree can be TRUE on. Run it after OrMatchFallbackVisitor: every
// InvertedIndexFallbackPredicate leaf then carries the exact set of rows on which
// its MATCH is TRUE, and any other leaf is unknown (it may be TRUE on any row).
//
// Since a filter keeps a row only when the predicate is TRUE, the TRUE set of
// (A OR B) is TRUE(A) | TRUE(B) and that of (A AND B) is TRUE(A) & TRUE(B), so
// the per-leaf bitmaps combine exactly, also under three-valued logic.
//
// The result is a superset of the subtree's TRUE rows. `exact` says it is the
// TRUE set itself (every leaf is answered by the index): the caller may then
// drop the subtree after narrowing the scan range by `rows`. Otherwise the
// subtree must still be evaluated per row, but `rows`, when present, can still
// narrow the scan range. An absent `rows` means "any row".
struct OrMatchIndexEvaluator {
    struct Result {
        std::optional<roaring::Roaring> rows;
        bool exact = false;
    };

    Result operator()(const PredicateColumnNode& node) const {
        const auto* pred = node.col_pred();
        if (pred->type() != PredicateType::kGinFallback) {
            return {};
        }
        return {down_cast<const InvertedIndexFallbackPredicate*>(pred)->get_bitmap(), true};
    }

    template <CompoundNodeType Type>
    Result operator()(const PredicateCompoundNode<Type>& node) const {
        if (node.empty()) {
            return {};
        }
        Result result{std::nullopt, true};
        bool first = true;
        for (auto child : node.children()) {
            Result child_result = child.visit(*this);
            result.exact &= child_result.exact;
            if constexpr (Type == CompoundNodeType::AND) {
                // An unknown child does not widen an intersection; skip it.
                if (!child_result.rows.has_value()) {
                    continue;
                }
                if (!result.rows.has_value()) {
                    result.rows = std::move(child_result.rows);
                } else {
                    *result.rows &= *child_result.rows;
                }
            } else {
                // An unknown child makes the union unknown.
                if (!child_result.rows.has_value()) {
                    return {};
                }
                if (first) {
                    result.rows = std::move(child_result.rows);
                } else {
                    *result.rows |= *child_result.rows;
                }
            }
            first = false;
        }
        if (!result.rows.has_value()) {
            result.exact = false;
        }
        return result;
    }
};

// Collects the column ids of every leaf in a predicate subtree.
struct PredicateColumnIdCollector {
    std::unordered_set<ColumnId>* column_ids;

    void operator()(const PredicateColumnNode& node) const { column_ids->insert(node.col_pred()->column_id()); }

    template <CompoundNodeType Type>
    void operator()(const PredicateCompoundNode<Type>& node) const {
        for (auto child : node.children()) {
            child.visit(*this);
        }
    }
};

} // namespace starrocks
