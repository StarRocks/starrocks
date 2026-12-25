#pragma once

#include <optional>
#include <utility>

#include "common/column_id.h"
#include "exprs/expr.h"
#include "exprs/expr_context.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/inverted_index_common.h"
#include "types/type_info.h"

namespace starrocks {
class ZoneMapDetail;
class RuntimeState;
class SlotDescriptor;
class ExprContext;
class BitmapIndexIterator;
class ObjectPool;
} // namespace starrocks

namespace starrocks {

class Column;

// This class is a bridge to connect ColumnPredicate which is used in scan/storage layer, and ExprContext which is
// used in computation layer. By bridging that, we can push more predicates from computation layer onto storage layer,
// hopefully to scan less data and boost performance.

// This class is supposed to be thread-safe, because
// 1. ExprContext* requires it and
// 2. we use `_tmp_select` when doing `evaluate_and` and `evaluate_or`.

// And this class has a big limitation that it does not support range evaluatation. In another word, `from` supposed to be 0 always.
// The fundamental reason is `ExprContext` requires `Column*` as a total piece, unless we can create a class to represent `ColumnSlice`.
// And that task is almost impossible.
class ColumnExprPredicate final : public ColumnPredicate {
public:
    static StatusOr<ColumnExprPredicate*> make_column_expr_predicate(TypeInfoPtr type_info, ColumnId column_id,
                                                                     RuntimeState* state, ExprContext* expr_ctx,
                                                                     const SlotDescriptor* slot_desc);

    ~ColumnExprPredicate() override;

    Status evaluate(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const override;
    Status evaluate_and(const Column* column, uint8_t* sel, uint16_t from, uint16_t to) const override;
    Status evaluate_or(const Column* column, uint8_t* sel, uint16_t from, uint16_t to) const override;

    bool is_match_expr() const;
    // False when an expression of it is not monotonic: then its zone_map_filter never drops a page.
    bool is_monotonic() const { return _monotonic; }
    bool zone_map_filter(const ZoneMapDetail& detail) const override;
    bool support_original_bloom_filter() const override { return false; }
    bool support_ngram_bloom_filter() const override { return _expr_ctxs[0]->support_ngram_bloom_filter(); }
    bool ngram_bloom_filter(const BloomFilter* bf, const NgramBloomFilterReaderOptions& reader_options) const override;
    PredicateType type() const override { return PredicateType::kExpr; }
    bool can_vectorized() const override { return true; }

    Status convert_to(const ColumnPredicate** output, const TypeInfoPtr& target_type_info,
                      ObjectPool* obj_pool) const override;
    std::string debug_string() const override;
    RuntimeState* runtime_state() const { return _state; }
    const SlotDescriptor* slot_desc() const { return _slot_desc; }

    // try to rewrite the predicate to equivalent one or more predicates that can be used on zone map index
    // output is only valid when returning Status::OK()
    // if output is empty, it means that the conditions of rewriting is not met
    // otherwise, it will contain one or more predicates which form the conjunction normal form
    Status try_to_rewrite_for_zone_map_filter(starrocks::ObjectPool* pool,
                                              std::vector<const ColumnExprPredicate*>* output) const;
    // Whether try_to_rewrite_for_zone_map_filter() produces predicates, checked without building them.
    bool has_zone_map_rewrite() const;
    // Narrows row_bitmap to the rows the predicate is TRUE on, by the index of `iterator`. When the index cannot
    // answer the predicate exactly (is_answered_exactly_by_inverted_index() is false), it only removes rows the
    // predicate cannot be TRUE on, and the predicate must still be evaluated on the rows left.
    Status seek_inverted_index(const std::string& column_name, InvertedIndexIterator* iterator,
                               roaring::Roaring* row_bitmap) const override;

    // Whether seek_inverted_index() yields exactly the rows the predicate is TRUE on. False for a MATCH_PHRASE:
    // the index keeps no term positions and yields the rows holding every term of the phrase.
    bool is_answered_exactly_by_inverted_index() const;

    const std::vector<ExprContext*>& get_expr_ctxs() const { return _expr_ctxs; }

private:
    ColumnExprPredicate(TypeInfoPtr type_info, ColumnId column_id, RuntimeState* state,
                        const SlotDescriptor* slot_desc);

    // Reads the raw positive-match posting list for the (NOT) LIKE/MATCH literal.
    // Only used by seek_inverted_index, which layers negation and NULL handling
    // on top; not part of the public predicate surface.
    StatusOr<std::optional<roaring::Roaring>> read_inverted_index(const std::string_view column_name,
                                                                  InvertedIndexIterator* iterator) const;

    void _add_expr_ctxs(const std::vector<ExprContext*>& expr_ctxs);

    // Take ownership of this expression, not necessary to clone
    void _add_expr_ctx(std::unique_ptr<ExprContext> expr_ctx);

    // Share the ownership, is necessary to clone it
    void _add_expr_ctx(ExprContext* expr_ctx);

    ObjectPool _pool;
    RuntimeState* _state;
    std::vector<ExprContext*> _expr_ctxs;
    const SlotDescriptor* _slot_desc;
    bool _monotonic{true};
    mutable std::vector<uint8_t> _tmp_select;
};

std::optional<InvertedIndexQueryType> choose_inverted_index_query_type(bool valid_like, bool valid_match,
                                                                       TExprOpcode::type op, std::string_view pattern);

class ColumnTruePredicate final : public ColumnPredicate {
public:
    ColumnTruePredicate(TypeInfoPtr type_info, ColumnId column_id) : ColumnPredicate(std::move(type_info), column_id) {}
    ~ColumnTruePredicate() override = default;
    Status evaluate(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const override;
    Status evaluate_and(const Column* column, uint8_t* sel, uint16_t from, uint16_t to) const override;
    Status evaluate_or(const Column* column, uint8_t* sel, uint16_t from, uint16_t to) const override;
    bool zone_map_filter(const ZoneMapDetail& detail) const override { return true; }
    bool support_original_bloom_filter() const override { return false; }
    PredicateType type() const override { return PredicateType::kTrue; }
    bool can_vectorized() const override { return true; }
    Status convert_to(const ColumnPredicate** output, const TypeInfoPtr& target_type_info,
                      ObjectPool* obj_pool) const override;
    std::string debug_string() const override;
};

} // namespace starrocks
