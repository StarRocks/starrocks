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

#include <gtest/gtest.h>

#include <memory>
#include <unordered_set>
#include <utility>
#include <vector>

#include "base/testutil/assert.h"
#include "column/field.h"
#include "column/schema.h"
#include "common/object_pool.h"
#include "storage/column_predicate_inverted_index_fallback.h"
#include "storage_primitive/column_expr_predicate.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/inverted_index_iterator.h"
#include "storage_primitive/predicate_tree/predicate_tree.h"
#include "types/logical_type.h"
#include "types/type_info.h"

namespace starrocks {

namespace {

// An untokenized index whose every lookup hits `rows`.
class FixedInvertedIndexIterator final : public InvertedIndexIterator {
public:
    FixedInvertedIndexIterator(roaring::Roaring rows, int* alive) : _rows(std::move(rows)), _alive(alive) { ++*_alive; }
    ~FixedInvertedIndexIterator() override { --*_alive; }

    Status read_from_inverted_index(std::string_view, const void*, InvertedIndexQueryType,
                                    roaring::Roaring* bit_map) override {
        *bit_map = _rows;
        return Status::OK();
    }
    Status read_null(std::string_view, roaring::Roaring*) override { return Status::OK(); }
    bool is_untokenized() const override { return true; }

private:
    const roaring::Roaring _rows;
    int* const _alive;
};

} // namespace

// Columns 0 and 1 are INT; only column 0 has an index, which answers any predicate with rows {2, 5, 7}.
class InvertedIndexEvaluatorTest : public ::testing::Test {
protected:
    static constexpr uint32_t kNumRows = 10;

    void SetUp() override {
        _schema = Schema(
                {std::make_shared<Field>(0, "c0", TYPE_INT, false), std::make_shared<Field>(1, "c1", TYPE_INT, false)});
    }

    void TearDown() override { EXPECT_EQ(0, _alive) << "the evaluator must delete the iterators it opened"; }

    InvertedIndexEvaluator::InvertedIndexIteratorSupplier supplier() {
        return [this](ColumnId cid,
                      const std::vector<const ColumnPredicate*>& predicates) -> StatusOr<InvertedIndexIterator*> {
            EXPECT_FALSE(predicates.empty());
            InvertedIndexIterator* iter = nullptr;
            if (cid == 0) {
                iter = new FixedInvertedIndexIterator(roaring::Roaring::bitmapOf(3, 2u, 5u, 7u), &_alive);
            }
            return iter;
        };
    }

    const ColumnPredicate* eq(ColumnId cid) {
        return _pool.add(new_column_eq_predicate(get_type_info(TYPE_INT), cid, "1"));
    }

    // A MATCH on `cid` whose index bitmap is loaded, as the evaluator leaves it inside an OR.
    const ColumnPredicate* loaded_match(ColumnId cid, roaring::Roaring rows) {
        auto wrapped = ColumnExprPredicate::make_column_expr_predicate(get_type_info(TYPE_VARCHAR), cid,
                                                                       /*state=*/nullptr, /*expr_ctx=*/nullptr,
                                                                       /*slot_desc=*/nullptr);
        CHECK(wrapped.ok());
        return _pool.add(new InvertedIndexFallbackPredicate(_pool.add(wrapped.value()), std::move(rows), &_rowids));
    }

    static PredicateOrNode or_of(const std::vector<const ColumnPredicate*>& preds) {
        PredicateOrNode node;
        for (const auto* pred : preds) {
            node.add_child(PredicateColumnNode(pred));
        }
        return node;
    }

    Schema _schema;
    ObjectPool _pool;
    std::vector<rowid_t> _rowids;
    int _alive = 0;
};

// ColumnPredicate::seek_inverted_index() of a comparison is a no-op on macOS, so nothing would be filtered.
#ifndef __APPLE__
TEST_F(InvertedIndexEvaluatorTest, drops_answered_predicates_and_keeps_the_rest) {
    const auto* c0 = eq(0);
    const auto* c1 = eq(1);
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(c0));
    root.add_child(PredicateColumnNode(c1));
    auto tree = PredicateTree::create(std::move(root));

    InvertedIndexEvaluator evaluator(_schema, &_pool);
    ASSERT_OK(evaluator.init(tree, kNumRows, supplier()));
    ASSERT_TRUE(evaluator.has_inverted_index());
    EXPECT_FALSE(evaluator.resolved_predicates());

    SparseRange<> range(3, kNumRows);
    ASSERT_OK(evaluator.evaluate(range, tree));
    EXPECT_EQ("([5,6), [7,8))", range.to_string());
    EXPECT_TRUE(evaluator.resolved_predicates());
    EXPECT_FALSE(tree.contains_column(0));
    EXPECT_TRUE(tree.contains_column(1));
    EXPECT_EQ((std::unordered_set<ColumnId>{0}), evaluator.prunable_columns());
    EXPECT_EQ(nullptr, evaluator.fallback_rowids());
}
#endif

TEST_F(InvertedIndexEvaluatorTest, drops_an_or_the_index_answers_exactly) {
    PredicateAndNode root;
    root.add_child(or_of({loaded_match(0, roaring::Roaring::bitmapOf(2, 1u, 4u)),
                          loaded_match(1, roaring::Roaring::bitmapOf(1, 8u))}));
    root.add_child(or_of({eq(0), eq(1)}));
    auto tree = PredicateTree::create(std::move(root));

    InvertedIndexEvaluator evaluator(_schema, &_pool);
    ASSERT_OK(evaluator.init(tree, kNumRows, supplier()));
    SparseRange<> range(0, kNumRows);
    ASSERT_OK(evaluator.evaluate(range, tree));

    // The second OR needs the column data, so it stays and keeps both columns from being pruned.
    EXPECT_EQ("([1,2), [4,5), [8,9))", range.to_string());
    EXPECT_TRUE(evaluator.resolved_predicates());
    EXPECT_EQ(1, tree.root().compound_children().size());
    EXPECT_TRUE(evaluator.prunable_columns().empty());
}

// A reused scan calls close(), and init() again only if it runs the inverted-index stage.
TEST_F(InvertedIndexEvaluatorTest, close_forgets_the_previous_scan) {
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(eq(0)));
    auto tree = PredicateTree::create(std::move(root));
    InvertedIndexEvaluator evaluator(_schema, &_pool);
    ASSERT_OK(evaluator.init(tree, kNumRows, supplier()));
    SparseRange<> range(0, kNumRows);
    ASSERT_OK(evaluator.evaluate(range, tree));
    ASSERT_TRUE(evaluator.resolved_predicates());

    evaluator.close();
    EXPECT_EQ(0, _alive);
    EXPECT_FALSE(evaluator.has_inverted_index());
    EXPECT_FALSE(evaluator.resolved_predicates());
    EXPECT_TRUE(evaluator.prunable_columns().empty());

    PredicateAndNode no_index_root;
    no_index_root.add_child(PredicateColumnNode(eq(1)));
    auto no_index_tree = PredicateTree::create(std::move(no_index_root));
    ASSERT_OK(evaluator.init(no_index_tree, kNumRows, supplier()));
    EXPECT_FALSE(evaluator.has_inverted_index());
}

} // namespace starrocks
