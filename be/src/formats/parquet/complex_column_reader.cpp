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

#include "formats/parquet/complex_column_reader.h"

#include <fmt/core.h>

#include <algorithm>
#include <boost/algorithm/string/predicate.hpp>
#include <limits>
#include <optional>
#include <string_view>
#include <unordered_set>

#include "base/container/raw_container.h"
#include "base/simd/simd.h"
#include "base/string/slice.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "column/variant_builder.h"
#include "column/variant_column.h"
#include "column/variant_encoder.h"
#include "common/object_pool.h"
#include "exprs/literal.h"
#include "formats/parquet/predicate_filter_evaluator.h"
#include "formats/parquet/schema.h"
#include "formats/scan_context.h"
#include "gutil/casts.h"
#include "gutil/strings/substitute.h"
#include "storage_primitive/column_and_predicate.h"
#include "storage_primitive/column_expr_predicate.h"
#include "types/type_info.h"
#include "types/variant_value.h"

namespace starrocks::parquet {

namespace {

TypeDescriptor resolve_virtual_slot_type(VariantColumnReader* source, const VariantPath& leaf_path) {
    if (source == nullptr) {
        return TYPE_UNKNOWN_DESC;
    }
    const TypeDescriptor* leaf_type = source->typed_value_read_type_for_path(leaf_path);
    if (leaf_type == nullptr) {
        return TYPE_UNKNOWN_DESC;
    }
    return *leaf_type;
}

const ShreddedFieldNode* find_shredded_field_node_for_path(const std::vector<ShreddedFieldNode>& shredded_fields,
                                                           const VariantPath& path) {
    if (path.empty()) return nullptr;
    const std::vector<ShreddedFieldNode>* current = &shredded_fields;
    const ShreddedFieldNode* found_node = nullptr;
    for (size_t i = 0; i < path.segments.size(); ++i) {
        const auto& seg = path.segments[i];
        if (!seg.is_object()) return nullptr;
        found_node = nullptr;
        for (const auto& node : *current) {
            if (node.name == seg.key) {
                found_node = &node;
                break;
            }
        }
        if (found_node == nullptr) return nullptr;
        if (i + 1 < path.segments.size()) {
            current = &found_node->children;
        }
    }
    return found_node;
}

// Returns the deepest shredded node on `path` when `path` itself is not shredded, or nullptr when
// `path` is shredded or no prefix of it is. The value at `path` then lives in that node's residual
// `value`, since a field shredded in typed_value never appears in its parent's residual.
const ShreddedFieldNode* find_deepest_shredded_ancestor_for_path(const std::vector<ShreddedFieldNode>& shredded_fields,
                                                                 const VariantPath& path) {
    const std::vector<ShreddedFieldNode>* current = &shredded_fields;
    const ShreddedFieldNode* ancestor = nullptr;
    for (const auto& seg : path.segments) {
        if (!seg.is_object()) break;
        const ShreddedFieldNode* found_node = nullptr;
        for (const auto& node : *current) {
            if (node.name == seg.key) {
                found_node = &node;
                break;
            }
        }
        if (found_node == nullptr) return ancestor;
        ancestor = found_node;
        current = &found_node->children;
    }
    // Every object segment is shredded: the path itself (or its array boundary) is the node.
    return nullptr;
}

// Integer rank for a lossless widening check; -1 for every other type.
static int integer_rank(LogicalType type) {
    switch (type) {
    case TYPE_TINYINT:
        return 0;
    case TYPE_SMALLINT:
        return 1;
    case TYPE_INT:
        return 2;
    case TYPE_BIGINT:
        return 3;
    default:
        return -1;
    }
}

// The value of an integer literal of a predicate on a `slot_type` column, widened to int64.
static std::optional<int64_t> integer_literal(const Datum& datum, LogicalType slot_type) {
    if (datum.is_null()) {
        return std::nullopt;
    }
    switch (slot_type) {
    case TYPE_TINYINT:
        return datum.get_int8();
    case TYPE_SMALLINT:
        return datum.get_int16();
    case TYPE_INT:
        return datum.get_int32();
    case TYPE_BIGINT:
        return datum.get_int64();
    default:
        return std::nullopt;
    }
}

static bool integer_fits(int64_t value, LogicalType type) {
    switch (type) {
    case TYPE_TINYINT:
        return value >= std::numeric_limits<int8_t>::min() && value <= std::numeric_limits<int8_t>::max();
    case TYPE_SMALLINT:
        return value >= std::numeric_limits<int16_t>::min() && value <= std::numeric_limits<int16_t>::max();
    case TYPE_INT:
        return value >= std::numeric_limits<int32_t>::min() && value <= std::numeric_limits<int32_t>::max();
    case TYPE_BIGINT:
        return true;
    default:
        return false;
    }
}

// Writers shred an integer path in the narrowest width that holds its values (int8/int16 for small numbers), while
// the virtual slot reads it as a wider integer. Comparing the narrower leaf values with a literal gives the same
// answer as comparing the widened values, as long as the literal itself fits the leaf type: convert_to() only
// converts the literal, and one outside the leaf range would wrap and prune matching rows. So a predicate can be
// delegated across the widening only when it has no literal (IS [NOT] NULL) or every literal fits the leaf type.
static bool can_delegate_across_integer_widening(const std::vector<const ColumnPredicate*>& predicates,
                                                 const TypeDescriptor& leaf_type, const TypeDescriptor& slot_type) {
    const int leaf_rank = integer_rank(leaf_type.type);
    const int slot_rank = integer_rank(slot_type.type);
    if (leaf_rank < 0 || slot_rank < 0 || leaf_rank > slot_rank) {
        return false;
    }
    for (const ColumnPredicate* predicate : predicates) {
        if (predicate == nullptr) {
            return false;
        }
        std::vector<Datum> literals;
        switch (predicate->type()) {
        case PredicateType::kIsNull:
        case PredicateType::kNotNull:
            continue;
        case PredicateType::kEQ:
        case PredicateType::kNE:
        case PredicateType::kGT:
        case PredicateType::kGE:
        case PredicateType::kLT:
        case PredicateType::kLE:
            literals.emplace_back(predicate->value());
            break;
        case PredicateType::kInList:
        case PredicateType::kNotInList:
            // A runtime bitset filter is an index-only IN whose convert_to() supports only its own type, and whose
            // values() enumerates every integer between its min and max. Keep it on the same-type path.
            if (predicate->is_index_filter_only()) {
                return false;
            }
            literals = predicate->values();
            if (literals.empty()) {
                return false;
            }
            break;
        default:
            return false;
        }
        for (const Datum& literal : literals) {
            std::optional<int64_t> value = integer_literal(literal, slot_type.type);
            if (!value.has_value() || !integer_fits(*value, leaf_type.type)) {
                return false;
            }
        }
    }
    return true;
}

// ---- A DECIMAL virtual column over a DECIMAL leaf ---------------------------------------------------------------------
// CAST(leaf AS DECIMAL(p2, s2)) of a leaf DECIMAL(p1, s1) with unscaled values U1 gives U2 = U1 * 10^(s2 - s1) when
// s1 <= s2 (exact), and a rounding of U1 / 10^(s1 - s2) when s1 > s2. The rounding is not assumed: U2 is taken to be
// floor(x) or ceil(x) of x = U1 / d, which holds for any rounding mode, so the restated bounds are widened by one unit
// of the target scale. A cast that overflows is NULL and satisfies no comparison, so a bound that
// also admits those values is only weaker.

bool is_decimal_type(LogicalType type) {
    return type == TYPE_DECIMAL32 || type == TYPE_DECIMAL64 || type == TYPE_DECIMAL128;
}

// The leaf is limited to 18 digits so that its unscaled values fit an int64_t and the arithmetic below fits 128 bits.
bool is_decimal_over_decimal(const TypeDescriptor& leaf_type, const TypeDescriptor& virtual_type) {
    return is_decimal_type(leaf_type.type) && is_decimal_type(virtual_type.type) && !(leaf_type == virtual_type) &&
           leaf_type.precision >= 1 && leaf_type.precision <= 18 && leaf_type.scale >= 0 &&
           leaf_type.scale <= leaf_type.precision && virtual_type.precision >= 1 && virtual_type.precision <= 38 &&
           virtual_type.scale >= 0 && virtual_type.scale <= virtual_type.precision;
}

StatusOr<int128_t> decimal_operand(const Datum& datum, LogicalType type) {
    switch (type) {
    case TYPE_DECIMAL32:
        return datum.get_int32();
    case TYPE_DECIMAL64:
        return datum.get_int64();
    case TYPE_DECIMAL128:
        return datum.get_int128();
    default:
        return Status::NotSupported(fmt::format("not a decimal type: {}", type));
    }
}

int128_t power_of_ten(int exponent) {
    int128_t value = 1;
    for (int i = 0; i < exponent; ++i) value *= 10;
    return value;
}

int128_t floor_divide(int128_t a, int128_t positive) {
    int128_t quotient = a / positive;
    if (a % positive != 0 && a < 0) --quotient;
    return quotient;
}

int128_t ceil_divide(int128_t a, int128_t positive) {
    int128_t quotient = a / positive;
    if (a % positive != 0 && a > 0) ++quotient;
    return quotient;
}

// a * d, where d <= 10^18: an |a| beyond 10^19 is already beyond every leaf value, so it is kept as a large sentinel
// that is still far from overflowing 128 bits.
int128_t scaled_up(int128_t a, int128_t d) {
    constexpr int128_t kBeyondLeaf = static_cast<int128_t>(1000000000000000000LL) * 10;
    if (a > kBeyondLeaf) return kBeyondLeaf * 1000000000000LL;
    if (a < -kBeyondLeaf) return -kBeyondLeaf * 1000000000000LL;
    return a * d;
}

// The unscaled leaf values U1 for which the cast value satisfies `U2 OP c`: inclusive bounds, either end missing.
struct LeafBounds {
    bool never = false;
    bool always = false;
    std::optional<int128_t> lower;
    std::optional<int128_t> upper;
};

LeafBounds decimal_comparison_bounds(PredicateType kind, int128_t c, int leaf_scale, int virtual_scale) {
    LeafBounds bounds;
    if (leaf_scale <= virtual_scale) {
        const int128_t k = power_of_ten(virtual_scale - leaf_scale);
        switch (kind) {
        case PredicateType::kEQ:
            if (c % k != 0) {
                bounds.never = true;
            } else {
                bounds.lower = bounds.upper = c / k;
            }
            break;
        case PredicateType::kLT:
            bounds.upper = ceil_divide(c, k) - 1;
            break;
        case PredicateType::kLE:
            bounds.upper = floor_divide(c, k);
            break;
        case PredicateType::kGT:
            bounds.lower = floor_divide(c, k) + 1;
            break;
        case PredicateType::kGE:
            bounds.lower = ceil_divide(c, k);
            break;
        default: // kNE: reads every row group
            bounds.always = true;
            break;
        }
        return bounds;
    }
    const int128_t d = power_of_ten(leaf_scale - virtual_scale);
    switch (kind) {
    case PredicateType::kEQ:
        bounds.lower = scaled_up(c - 1, d) + 1;
        bounds.upper = scaled_up(c + 1, d) - 1;
        break;
    case PredicateType::kLT:
        bounds.upper = scaled_up(c, d) - 1;
        break;
    case PredicateType::kLE:
        bounds.upper = scaled_up(c + 1, d) - 1;
        break;
    case PredicateType::kGT:
        bounds.lower = scaled_up(c, d) + 1;
        break;
    case PredicateType::kGE:
        bounds.lower = scaled_up(c - 1, d) + 1;
        break;
    default:
        bounds.always = true;
        break;
    }
    return bounds;
}

// Restates predicates on a DECIMAL virtual column as predicates on the DECIMAL leaf; anything else reads the row group.
Status rewrite_decimal_over_decimal_predicates(const std::vector<const ColumnPredicate*>& predicates,
                                               const TypeDescriptor& leaf_type, const TypeDescriptor& virtual_type,
                                               ObjectPool* pool,
                                               std::vector<const ColumnPredicate*>* rewritten_predicates) {
    TypeInfoPtr leaf_info = get_type_info(leaf_type);
    if (leaf_info == nullptr) {
        return Status::NotSupported(fmt::format("unsupported delegate leaf type: {}", leaf_type.debug_string()));
    }
    const int64_t max_unscaled = static_cast<int64_t>(power_of_ten(leaf_type.precision) - 1);
    auto datum = [&](int64_t unscaled) -> Datum {
        switch (leaf_type.type) {
        case TYPE_DECIMAL32:
            return Datum(static_cast<int32_t>(unscaled));
        case TYPE_DECIMAL64:
            return Datum(static_cast<int64_t>(unscaled));
        default:
            return Datum(static_cast<int128_t>(unscaled));
        }
    };
    // The cast of a leaf value is NULL when it does not fit the virtual type, which also satisfies IS NULL.
    const bool cast_can_overflow =
            virtual_type.precision - virtual_type.scale <
            leaf_type.precision - leaf_type.scale + (leaf_type.scale > virtual_type.scale ? 1 : 0);

    for (const ColumnPredicate* predicate : predicates) {
        if (predicate == nullptr) {
            return Status::InvalidArgument("predicate should not be null");
        }
        const ColumnId id = predicate->column_id();
        const PredicateType kind = predicate->type();
        const LogicalType operand_type = predicate->type_info()->type();
        LeafBounds bounds;
        switch (kind) {
        case PredicateType::kNE:
        case PredicateType::kNotInList:
            // They would be restated as a bound that accepts every page, which only makes the page index read and check
            // every page for nothing: read the row group as before.
            return Status::NotSupported("<> and NOT IN are not restated on the decimal leaf");
        case PredicateType::kEQ:
        case PredicateType::kLT:
        case PredicateType::kLE:
        case PredicateType::kGT:
        case PredicateType::kGE: {
            ASSIGN_OR_RETURN(const int128_t operand, decimal_operand(predicate->value(), operand_type));
            bounds = decimal_comparison_bounds(kind, operand, leaf_type.scale, virtual_type.scale);
            break;
        }
        case PredicateType::kInList: {
            // A runtime bitset filter is an index-only IN whose values() enumerates every integer between its min and
            // max, once per row group, page index and bloom filter pass. Read the row group instead.
            if (predicate->is_index_filter_only()) {
                return Status::NotSupported("an index-only IN predicate is not restated on the decimal leaf");
            }
            // The union of the ranges of the operands: from the lowest lower bound to the highest upper bound.
            bool any = false;
            int128_t lowest = 0;
            int128_t highest = 0;
            for (const Datum& value : predicate->values()) {
                ASSIGN_OR_RETURN(const int128_t operand, decimal_operand(value, operand_type));
                const LeafBounds one =
                        decimal_comparison_bounds(PredicateType::kEQ, operand, leaf_type.scale, virtual_type.scale);
                if (one.never) continue;
                lowest = any ? std::min(lowest, *one.lower) : *one.lower;
                highest = any ? std::max(highest, *one.upper) : *one.upper;
                any = true;
            }
            bounds.never = !any;
            if (any) {
                bounds.lower = lowest;
                bounds.upper = highest;
            }
            break;
        }
        case PredicateType::kIsNull:
        case PredicateType::kNotNull: {
            if (kind == PredicateType::kIsNull && cast_can_overflow) {
                return Status::NotSupported("IS NULL of a cast that can overflow is not restated on the decimal leaf");
            }
            ColumnPredicate* null_predicate = new_column_null_predicate(leaf_info, id, kind == PredicateType::kIsNull);
            pool->add(null_predicate);
            rewritten_predicates->emplace_back(null_predicate);
            continue;
        }
        default:
            return Status::NotSupported(
                    fmt::format("predicate type {} cannot be restated on the decimal leaf", static_cast<int>(kind)));
        }

        // Clamp the bounds to the values of the leaf: a bound beyond them decides the outcome.
        if (!bounds.never && !bounds.always) {
            if (bounds.lower.has_value() && *bounds.lower > max_unscaled) bounds.never = true;
            if (bounds.upper.has_value() && *bounds.upper < -max_unscaled) bounds.never = true;
            if (bounds.lower.has_value() && *bounds.lower <= -max_unscaled) bounds.lower.reset();
            if (bounds.upper.has_value() && *bounds.upper >= max_unscaled) bounds.upper.reset();
            if (!bounds.never && !bounds.lower.has_value() && !bounds.upper.has_value()) bounds.always = true;
            if (!bounds.never && bounds.lower.has_value() && bounds.upper.has_value() &&
                *bounds.lower > *bounds.upper) {
                bounds.never = true;
            }
        }

        const ColumnPredicate* rewritten = nullptr;
        if (bounds.never) {
            rewritten = pool->add(new_column_lt_predicate_from_datum(leaf_info, id, datum(-max_unscaled)));
        } else if (bounds.always) {
            rewritten = pool->add(new_column_ge_predicate_from_datum(leaf_info, id, datum(-max_unscaled)));
        } else {
            std::vector<const ColumnPredicate*> children;
            if (bounds.lower.has_value()) {
                children.push_back(pool->add(
                        new_column_ge_predicate_from_datum(leaf_info, id, datum(static_cast<int64_t>(*bounds.lower)))));
            }
            if (bounds.upper.has_value()) {
                children.push_back(pool->add(
                        new_column_le_predicate_from_datum(leaf_info, id, datum(static_cast<int64_t>(*bounds.upper)))));
            }
            // One bound is the predicate itself; two bounds are one conjunction, so the caller's AND / OR is kept.
            rewritten = children.size() == 1 ? children[0] : pool->add(new ColumnAndPredicate(leaf_info, id, children));
        }
        if (rewritten == nullptr) {
            return Status::InternalError("could not build the predicate on the decimal leaf");
        }
        rewritten_predicates->emplace_back(rewritten);
    }
    return Status::OK();
}

// ---- LIKE 'prefix%' on a string leaf ----------------------------------------------------------------------------------
// A LIKE is not monotonic, so as an expression predicate it never skips a row group. A pattern that starts with literal
// characters can only match strings from `prefix` up to, but not including, the prefix with its last byte incremented, so
// it is restated as that range on the statistics of the leaf. Strings are compared bytewise, as the statistics are.

// The bytes before the first wildcard of `pattern` (`\` escapes the next byte).
// A pattern with an escape that has no byte after it, or with a NUL byte, gets no prefix: the LIKE evaluation does not
// treat them as plain bytes (a dangling escape is dropped, a NUL ends the compiled pattern), so no range is derived.
std::string like_literal_prefix(std::string_view pattern) {
    std::string prefix;
    if (pattern.find('\0') != std::string_view::npos) {
        return prefix;
    }
    for (size_t i = 0; i < pattern.size(); ++i) {
        const char c = pattern[i];
        if (c == '%' || c == '_') {
            break;
        }
        if (c == '\\') {
            if (i + 1 >= pattern.size()) {
                return std::string();
            }
            ++i;
        }
        prefix.push_back(pattern[i]);
    }
    return prefix;
}

// The smallest string greater than every string that starts with `prefix`; false when there is none (all bytes 0xFF).
bool like_prefix_upper_bound(std::string prefix, std::string* upper) {
    while (!prefix.empty() && static_cast<uint8_t>(prefix.back()) == 0xFF) {
        prefix.pop_back();
    }
    if (prefix.empty()) {
        return false;
    }
    prefix.back() = static_cast<char>(static_cast<uint8_t>(prefix.back()) + 1);
    *upper = std::move(prefix);
    return true;
}

// The range predicate for `slot LIKE 'literal-prefix...'`, or nullptr when `predicate` is anything else, the pattern has no
// literal prefix, or the leaf is not a string.
const ColumnPredicate* restate_like_prefix(const ColumnPredicate* predicate, const TypeInfoPtr& leaf_info,
                                           ObjectPool* pool) {
    if (leaf_info->type() != TYPE_VARCHAR && leaf_info->type() != TYPE_CHAR) {
        return nullptr;
    }
    const auto* expr_predicate = dynamic_cast<const ColumnExprPredicate*>(predicate);
    if (expr_predicate == nullptr || expr_predicate->get_expr_ctxs().size() != 1) {
        return nullptr;
    }
    ExprContext* context = expr_predicate->get_expr_ctxs().front();
    const Expr* like = context->root();
    if (like->node_type() != TExprNodeType::FUNCTION_CALL && like->node_type() != TExprNodeType::LIKE_PRED) {
        return nullptr;
    }
    if (!boost::iequals(like->fn().name.function_name, "like") || like->get_num_children() != 2 ||
        !like->get_child(0)->is_slotref()) {
        return nullptr;
    }
    Expr* pattern_expr = like->get_child(1);
    if (!pattern_expr->is_constant()) {
        return nullptr;
    }
    auto pattern_column = pattern_expr->evaluate_const(context);
    if (!pattern_column.ok() || pattern_column.value() == nullptr || pattern_column.value()->is_null(0)) {
        return nullptr;
    }
    const auto* data = ColumnHelper::get_data_column(pattern_column.value().get());
    const Slice pattern_slice = down_cast<const BinaryColumn*>(data)->get_slice(0);

    const std::string prefix = like_literal_prefix(std::string_view(pattern_slice.data, pattern_slice.size));
    if (prefix.empty()) {
        return nullptr;
    }
    const ColumnId id = predicate->column_id();
    std::vector<const ColumnPredicate*> bounds;
    bounds.push_back(pool->add(new_column_ge_predicate(leaf_info, id, Slice(prefix))));
    // A pattern without a wildcard is restated as the same prefix range, not as an equality: the LIKE is compiled to
    // `^...$` and `$` also matches before a trailing newline, so 'a\n' LIKE 'a' is true.
    std::string upper;
    if (like_prefix_upper_bound(prefix, &upper)) {
        bounds.push_back(pool->add(new_column_lt_predicate(leaf_info, id, Slice(upper))));
    }
    return bounds.size() == 1 ? bounds[0] : pool->add(new ColumnAndPredicate(leaf_info, id, bounds));
}

Status rewrite_delegate_predicates(const std::vector<const ColumnPredicate*>& predicates,
                                   const TypeDescriptor& target_type_desc, ObjectPool* pool,
                                   std::vector<const ColumnPredicate*>* rewritten_predicates) {
    DCHECK(pool != nullptr);
    DCHECK(rewritten_predicates != nullptr);

    TypeInfoPtr target_type_info = get_type_info(target_type_desc);
    if (target_type_info == nullptr) {
        return Status::NotSupported(fmt::format("unsupported delegate leaf type: {}", target_type_desc.debug_string()));
    }

    rewritten_predicates->reserve(predicates.size());
    for (const ColumnPredicate* predicate : predicates) {
        if (predicate == nullptr) {
            return Status::InvalidArgument("predicate should not be null");
        }

        if (const ColumnPredicate* like_range = restate_like_prefix(predicate, target_type_info, pool);
            like_range != nullptr) {
            rewritten_predicates->emplace_back(like_range);
            continue;
        }

        const ColumnPredicate* rewritten = nullptr;
        RETURN_IF_ERROR(predicate->convert_to(&rewritten, target_type_info, pool));
        if (rewritten == nullptr) {
            return Status::InternalError("predicate convert_to returned null");
        }
        rewritten_predicates->emplace_back(rewritten);
    }
    return Status::OK();
}

} // namespace

// File-scope helper — avoids repeated construction and deduplicate the several
// `static const TypeDescriptor k_variant_type` locals scattered through the file.
static const TypeDescriptor& variant_type_desc() {
    static const TypeDescriptor k = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    return k;
}

static const TypeDescriptor& array_varbinary_type_desc() {
    static const TypeDescriptor k = TypeDescriptor::create_array_type(TYPE_VARBINARY_DESC);
    return k;
}

template <typename TOffset, typename TIsNull>
static void def_rep_to_offset(const LevelInfo& level_info, const level_t* def_levels, const level_t* rep_levels,
                              size_t num_levels, TOffset* offsets, TIsNull* is_nulls, size_t* num_offsets,
                              bool* has_null) {
    size_t offset_pos = 0;
    for (int i = 0; i < num_levels; ++i) {
        // when def_level is less than immediate_repeated_ancestor_def_level, it means that level
        // will affect its ancestor.
        // when rep_level is greater than max_rep_level, this means that level affects its
        // descendants.
        // So we can skip this levels
        if (def_levels[i] < level_info.immediate_repeated_ancestor_def_level ||
            rep_levels[i] > level_info.max_rep_level) {
            continue;
        }
        if (rep_levels[i] == level_info.max_rep_level) {
            offsets[offset_pos]++;
            continue;
        }

        // Start for a new row
        offset_pos++;
        offsets[offset_pos] = offsets[offset_pos - 1];
        if (def_levels[i] >= level_info.max_def_level) {
            offsets[offset_pos]++;
        }

        // when def_level equals with max_def_level, this is a non null element or a required element
        // when def_level equals with (max_def_level - 1), this indicates an empty array
        // when def_level less than (max_def_level - 1) it means this array is null
        if (def_levels[i] >= level_info.max_def_level - 1) {
            is_nulls[offset_pos - 1] = 0;
        } else {
            is_nulls[offset_pos - 1] = 1;
            *has_null = true;
        }
    }
    *num_offsets = offset_pos;
}

Status ListColumnReader::read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) {
    NullableColumn* nullable_column = nullptr;
    ArrayColumn* array_column = nullptr;
    if (dst->is_nullable()) {
        nullable_column = down_cast<NullableColumn*>(dst->as_mutable_raw_ptr());
        DCHECK(nullable_column->data_column_raw_ptr()->is_array());
        array_column = down_cast<ArrayColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(dst->is_array());
        DCHECK(!get_column_parquet_field()->is_nullable);
        array_column = down_cast<ArrayColumn*>(dst->as_mutable_raw_ptr());
    }
    ColumnPtr& child_column = array_column->elements_column();
    RETURN_IF_ERROR(_element_reader->read_range(range, filter, child_column));

    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;
    _element_reader->get_levels(&def_levels, &rep_levels, &num_levels);

    auto& offsets = array_column->offsets_column_raw_ptr()->get_data();
    // def_rep_to_offset writes every offset after offsets[0] and every null flag it produces, so neither needs
    // zero filling to the worst case of one row per level.
    raw::stl_vector_resize_uninitialized(&offsets, num_levels + 1);
    NullColumn null_column;
    auto& is_nulls = null_column.get_data();
    raw::stl_vector_resize_uninitialized(&is_nulls, num_levels);
    size_t num_offsets = 0;
    bool has_null = false;
    def_rep_to_offset(get_column_parquet_field()->level_info, def_levels, rep_levels, num_levels, &offsets[0],
                      &is_nulls[0], &num_offsets, &has_null);
    offsets.resize(num_offsets + 1);
    is_nulls.resize(num_offsets);

    if (dst->is_nullable()) {
        DCHECK(nullable_column != nullptr);
        nullable_column->null_column_raw_ptr()->swap_column(null_column);
        nullable_column->set_has_null(has_null);
    }

    return Status::OK();
}

Status ListColumnReader::fill_dst_column(ColumnPtr& dst, ColumnPtr& src_in) {
    auto* src = src_in->as_mutable_raw_ptr();
    auto* dst_mut = dst->as_mutable_raw_ptr();
    ArrayColumn* array_column_src = nullptr;
    ArrayColumn* array_column_dst = nullptr;
    if (src->is_nullable()) {
        NullableColumn* nullable_column_src = down_cast<NullableColumn*>(src);
        DCHECK(nullable_column_src->data_column_raw_ptr()->is_array());
        array_column_src = down_cast<ArrayColumn*>(nullable_column_src->data_column_raw_ptr());
        NullableColumn* nullable_column_dst = down_cast<NullableColumn*>(dst_mut);
        DCHECK(nullable_column_dst->data_column_raw_ptr()->is_array());
        array_column_dst = down_cast<ArrayColumn*>(nullable_column_dst->data_column_raw_ptr());
        nullable_column_dst->swap_null_column(*nullable_column_src);
    } else {
        DCHECK(src->is_array());
        DCHECK(dst->is_array());
        DCHECK(!get_column_parquet_field()->is_nullable);
        array_column_src = down_cast<ArrayColumn*>(src);
        array_column_dst = down_cast<ArrayColumn*>(dst_mut);
    }
    auto* dst_offsets = array_column_dst->offsets_column_raw_ptr();
    auto* src_offsets = array_column_src->offsets_column_raw_ptr();
    dst_offsets->swap_column(*src_offsets);

    auto& dst_elements = array_column_dst->elements_column();
    auto& src_elements = array_column_src->elements_column();
    RETURN_IF_ERROR(_element_reader->fill_dst_column(dst_elements, src_elements));
    return Status::OK();
}

Status ListColumnReader::finalize_lazy_state(ColumnPtr& col) {
    auto* col_mut = col->as_mutable_raw_ptr();
    ArrayColumn* array_column = nullptr;
    if (col->is_nullable()) {
        NullableColumn* nullable_column = down_cast<NullableColumn*>(col_mut);
        DCHECK(nullable_column->data_column_raw_ptr()->is_array());
        array_column = down_cast<ArrayColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(col->is_array());
        array_column = down_cast<ArrayColumn*>(col_mut);
    }
    auto& elements = array_column->elements_column();
    RETURN_IF_ERROR(_element_reader->finalize_lazy_state(elements));
    return Status::OK();
}

Status MapColumnReader::read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) {
    NullableColumn* nullable_column = nullptr;
    MapColumn* map_column = nullptr;
    if (dst->is_nullable()) {
        nullable_column = down_cast<NullableColumn*>(dst->as_mutable_raw_ptr());
        DCHECK(nullable_column->data_column_raw_ptr()->is_map());
        map_column = down_cast<MapColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(dst->is_map());
        DCHECK(!get_column_parquet_field()->is_nullable);
        map_column = down_cast<MapColumn*>(dst->as_mutable_raw_ptr());
    }
    auto& key_column = map_column->keys_column();
    auto& value_column = map_column->values_column();
    if (_key_reader != nullptr) {
        RETURN_IF_ERROR(_key_reader->read_range(range, filter, key_column));
    }

    if (_value_reader != nullptr) {
        RETURN_IF_ERROR(_value_reader->read_range(range, filter, value_column));
    }

    // if neither key_reader not value_reader is nullptr , check the value_column size is the same with key_column
    DCHECK((_key_reader == nullptr) || (_value_reader == nullptr) || (value_column->size() == key_column->size()));

    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;

    if (_key_reader != nullptr) {
        _key_reader->get_levels(&def_levels, &rep_levels, &num_levels);
    } else if (_value_reader != nullptr) {
        _value_reader->get_levels(&def_levels, &rep_levels, &num_levels);
    } else {
        DCHECK(false) << "Unreachable!";
    }

    auto& offsets = map_column->offsets_column_raw_ptr()->get_data();
    // def_rep_to_offset writes every offset after offsets[0] and every null flag it produces, so neither needs
    // zero filling to the worst case of one row per level.
    raw::stl_vector_resize_uninitialized(&offsets, num_levels + 1);
    NullColumn null_column;
    auto& is_nulls = null_column.get_data();
    raw::stl_vector_resize_uninitialized(&is_nulls, num_levels);
    size_t num_offsets = 0;
    bool has_null = false;

    // ParquetFiled Map -> Map<Struct<key,value>>
    def_rep_to_offset(get_column_parquet_field()->level_info, def_levels, rep_levels, num_levels, &offsets[0],
                      &is_nulls[0], &num_offsets, &has_null);
    offsets.resize(num_offsets + 1);
    is_nulls.resize(num_offsets);

    // fill with default
    if (_key_reader == nullptr) {
        key_column->as_mutable_raw_ptr()->append_default(offsets.back());
    }
    if (_value_reader == nullptr) {
        value_column->as_mutable_raw_ptr()->append_default(offsets.back());
    }

    if (dst->is_nullable()) {
        DCHECK(nullable_column != nullptr);
        nullable_column->null_column_raw_ptr()->swap_column(null_column);
        nullable_column->set_has_null(has_null);
    }

    return Status::OK();
}

Status StructColumnReader::read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) {
    NullableColumn* nullable_column = nullptr;
    StructColumn* struct_column = nullptr;
    if (dst->is_nullable()) {
        nullable_column = down_cast<NullableColumn*>(dst->as_mutable_raw_ptr());
        DCHECK(nullable_column->data_column_raw_ptr()->is_struct());
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(dst->is_struct());
        DCHECK(!get_column_parquet_field()->is_nullable);
        struct_column = down_cast<StructColumn*>(dst->as_mutable_raw_ptr());
    }

    const auto& field_names = struct_column->field_names();

    DCHECK_EQ(field_names.size(), _child_readers.size());

    // Fill data for subfield column reader
    size_t real_read = 0;
    bool first_read = true;
    for (size_t i = 0; i < field_names.size(); i++) {
        const auto& field_name = field_names[i];
        if (LIKELY(_child_readers.find(field_name) != _child_readers.end())) {
            if (_child_readers[field_name] != nullptr) {
                ASSIGN_OR_RETURN(auto& child_column, struct_column->field_column(field_name));
                RETURN_IF_ERROR(_child_readers[field_name]->read_range(range, filter, child_column));
                real_read = child_column->size();
                first_read = false;
            }
        } else {
            return Status::InternalError(strings::Substitute("there is no match subfield reader for $0", field_name));
        }
    }

    if (first_read && _level_source_reader != nullptr) {
        // No used subfield is in the file: read the level source only for the row count and the struct's nulls.
        ColumnPtr level_source_column = ColumnHelper::create_column(*_level_source_type, true);
        RETURN_IF_ERROR(_level_source_reader->read_range(range, filter, level_source_column));
        real_read = level_source_column->size();
        first_read = false;
    }

    if (UNLIKELY(first_read)) {
        return Status::InternalError(strings::Substitute("All used subfield of struct type $0 is not exist",
                                                         get_column_parquet_field()->name));
    }

    for (size_t i = 0; i < field_names.size(); i++) {
        const auto& field_name = field_names[i];
        if (_child_readers[field_name] == nullptr) {
            ASSIGN_OR_RETURN(auto* child_column, struct_column->field_column_raw_ptr(field_name));

            if (auto it = _default_columns.find(field_name); it != _default_columns.end()) {
                child_column->append_value_multiple_times(*it->second, 0, real_read);
            } else {
                child_column->append_default(real_read);
            }
        }
    }

    if (dst->is_nullable()) {
        DCHECK(nullable_column != nullptr);
        size_t row_nums = struct_column->fields()[0]->size();
        NullColumn null_column(row_nums, 0);
        auto& is_nulls = null_column.get_data();
        bool has_null = false;
        _handle_null_rows(is_nulls.data(), &has_null, row_nums);

        nullable_column->null_column_raw_ptr()->swap_column(null_column);
        nullable_column->set_has_null(has_null);
    }
    return Status::OK();
}

bool StructColumnReader::try_to_use_dict_filter(ExprContext* ctx, bool is_decode_needed, const SlotId slotId,
                                                const std::vector<std::string>& sub_field_path, const size_t& layer) {
    if (sub_field_path.size() <= layer) {
        return false;
    }
    const std::string& sub_field = sub_field_path[layer];
    if (_child_readers.find(sub_field) == _child_readers.end()) {
        return false;
    }

    if (_child_readers[sub_field] == nullptr) {
        return false;
    }
    return _child_readers[sub_field]->try_to_use_dict_filter(ctx, is_decode_needed, slotId, sub_field_path, layer + 1);
}

Status StructColumnReader::filter_dict_column(ColumnPtr& column, Filter* filter,
                                              const std::vector<std::string>& sub_field_path, const size_t& layer) {
    const std::string& sub_field = sub_field_path[layer];
    auto* column_mut = column->as_mutable_raw_ptr();
    StructColumn* struct_column = nullptr;
    if (column->is_nullable()) {
        NullableColumn* nullable_column = down_cast<NullableColumn*>(column_mut);
        DCHECK(nullable_column->data_column_raw_ptr()->is_struct());
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(column->is_struct());
        DCHECK(!get_column_parquet_field()->is_nullable);
        struct_column = down_cast<StructColumn*>(column_mut);
    }
    ASSIGN_OR_RETURN(auto& field_col, struct_column->field_column(sub_field));
    auto ans = _child_readers[sub_field]->filter_dict_column(field_col, filter, sub_field_path, layer + 1);
    return ans;
}

Status StructColumnReader::fill_dst_column(ColumnPtr& dst, ColumnPtr& src) {
    auto* src_mut = src->as_mutable_raw_ptr();
    auto* dst_mut = dst->as_mutable_raw_ptr();
    StructColumn* struct_column_src = nullptr;
    StructColumn* struct_column_dst = nullptr;
    if (src->is_nullable()) {
        NullableColumn* nullable_column_src = down_cast<NullableColumn*>(src_mut);
        DCHECK(nullable_column_src->data_column_raw_ptr()->is_struct());
        struct_column_src = down_cast<StructColumn*>(nullable_column_src->data_column_raw_ptr());
        NullableColumn* nullable_column_dst = down_cast<NullableColumn*>(dst_mut);
        DCHECK(nullable_column_dst->data_column_raw_ptr()->is_struct());
        struct_column_dst = down_cast<StructColumn*>(nullable_column_dst->data_column_raw_ptr());
        nullable_column_dst->swap_null_column(*nullable_column_src);
    } else {
        DCHECK(src->is_struct());
        DCHECK(dst->is_struct());
        DCHECK(!get_column_parquet_field()->is_nullable);
        struct_column_src = down_cast<StructColumn*>(src_mut);
        struct_column_dst = down_cast<StructColumn*>(dst_mut);
    }
    const auto& field_names = struct_column_dst->field_names();
    for (size_t i = 0; i < field_names.size(); i++) {
        const auto& field_name = field_names[i];
        if (LIKELY(_child_readers.find(field_name) != _child_readers.end())) {
            if (_child_readers[field_name] == nullptr) {
                ASSIGN_OR_RETURN(auto* dst_field, struct_column_dst->field_column_raw_ptr(field_name));
                ASSIGN_OR_RETURN(auto* src_field, struct_column_src->field_column_raw_ptr(field_name));

                dst_field->swap_column(*src_field);
            } else {
                ASSIGN_OR_RETURN(auto& dst_field, struct_column_dst->field_column(field_name));
                ASSIGN_OR_RETURN(auto& src_field, struct_column_src->field_column(field_name));
                RETURN_IF_ERROR(_child_readers[field_name]->fill_dst_column(dst_field, src_field));
            }
        } else {
            return Status::InternalError(strings::Substitute("there is no match subfield reader for $0", field_name));
        }
    }
    return Status::OK();
}

Status StructColumnReader::finalize_lazy_state(ColumnPtr& col) {
    auto* col_mut = col->as_mutable_raw_ptr();
    StructColumn* struct_column = nullptr;
    if (col->is_nullable()) {
        NullableColumn* nullable_column = down_cast<NullableColumn*>(col_mut);
        DCHECK(nullable_column->data_column_raw_ptr()->is_struct());
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(col->is_struct());
        struct_column = down_cast<StructColumn*>(col_mut);
    }
    const auto& field_names = struct_column->field_names();
    for (size_t i = 0; i < field_names.size(); i++) {
        const auto& field_name = field_names[i];
        auto it = _child_readers.find(field_name);
        if (it != _child_readers.end() && it->second != nullptr) {
            ASSIGN_OR_RETURN(auto& child_col, struct_column->field_column(field_name));
            RETURN_IF_ERROR(it->second->finalize_lazy_state(child_col));
        }
    }
    return Status::OK();
}

StatusOr<bool> StructColumnReader::row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                                             CompoundNodeType pred_relation,
                                                             const uint64_t rg_first_row,
                                                             const uint64_t rg_num_rows) const {
    ObjectPool pool;

    auto is_filtered = [&](const ColumnPredicate* predicate) -> bool {
        std::vector<std::string> subfield{};
        auto res = _try_to_rewrite_subfield_expr(&pool, predicate, &subfield);
        // rewrite failed, always return true, select all
        RETURN_IF(!res.ok(), false);

        ColumnPredicate* rewritten_subfield_predicate = res.value();
        pool.add(rewritten_subfield_predicate);

        const ColumnReader* column_reader = get_child_column_reader(subfield);

        RETURN_IF(column_reader == nullptr, false);
        // make sure ColumnReader is scalar column
        RETURN_IF(column_reader->get_column_parquet_field()->type != ColumnType::SCALAR, false);

        auto ret = column_reader->row_group_zone_map_filter({rewritten_subfield_predicate}, pred_relation, rg_first_row,
                                                            rg_num_rows);
        // row_group_zone_map_filter failed, always return true, select all
        if (!ret.ok()) {
            LOG(WARNING) << "row_group_zone_map_filter failed, skipping filter: " << ret.status().to_string();
            return false;
        }

        return ret.value();
    };

    std::vector<const ColumnPredicate*> rewritten_predicates;
    RETURN_IF_ERROR(_rewrite_column_expr_predicate(&pool, predicates, rewritten_predicates));
    if (rewritten_predicates.empty()) {
        return false;
    } else if (pred_relation == CompoundNodeType::AND) {
        return std::ranges::any_of(rewritten_predicates, [&](const auto* pred) { return is_filtered(pred); });
    } else {
        return std::ranges::all_of(rewritten_predicates, [&](const auto* pred) { return is_filtered(pred); });
    }
}

StatusOr<bool> StructColumnReader::page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                                              SparseRange<uint64_t>* row_ranges,
                                                              CompoundNodeType pred_relation,
                                                              const uint64_t rg_first_row, const uint64_t rg_num_rows) {
    DCHECK(row_ranges->empty());
    ObjectPool pool;

    auto handle_page_index = [&](const ColumnPredicate* predicate, SparseRange<uint64_t>* cur_row_ranges) -> bool {
        DCHECK(cur_row_ranges->empty());
        std::vector<std::string> subfield{};
        auto res = _try_to_rewrite_subfield_expr(&pool, predicate, &subfield);
        // rewrite failed, always return false, means no page index happened
        RETURN_IF(!res.ok(), false);

        ColumnPredicate* rewrite_subfield_predicate = res.value();
        pool.add(rewrite_subfield_predicate);

        ColumnReader* column_reader = get_child_column_reader(subfield);

        RETURN_IF(column_reader == nullptr, false);
        // make sure ColumnReader is scalar column
        RETURN_IF(column_reader->get_column_parquet_field()->type != ColumnType::SCALAR, false);

        auto ret = column_reader->page_index_zone_map_filter({rewrite_subfield_predicate}, cur_row_ranges,
                                                             pred_relation, rg_first_row, rg_num_rows);
        // page_index_zone_map_filter failed, always return false, no page index filter happened
        if (!ret.ok()) {
            LOG(WARNING) << "page_index_zone_map_filter failed, skipping filter: " << ret.status().to_string();
            return false;
        }

        return ret.value();
    };

    std::vector<const ColumnPredicate*> rewritten_predicates;
    RETURN_IF_ERROR(_rewrite_column_expr_predicate(&pool, predicates, rewritten_predicates));

    std::optional<SparseRange<uint64_t>> result_sparse_range = std::nullopt;

    for (const ColumnPredicate* predicate : rewritten_predicates) {
        SparseRange<uint64_t> tmp_row_ranges;

        if (!handle_page_index(predicate, &tmp_row_ranges)) {
            // no page index filter happened, means select all
            tmp_row_ranges.add({rg_first_row, rg_first_row + rg_num_rows});
        }

        if (pred_relation == CompoundNodeType::AND) {
            PredicateFilterEvaluatorUtils::merge_row_ranges<CompoundNodeType::AND>(result_sparse_range, tmp_row_ranges);
        } else {
            PredicateFilterEvaluatorUtils::merge_row_ranges<CompoundNodeType::OR>(result_sparse_range, tmp_row_ranges);
        }
    }

    if (!result_sparse_range.has_value()) {
        return false;
    }
    *row_ranges = std::move(result_sparse_range.value());
    return row_ranges->span_size() < rg_num_rows;
}

StatusOr<bool> StructColumnReader::row_group_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                                          CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                                          const uint64_t rg_num_rows) const {
    ObjectPool pool;

    auto is_filtered = [&](const ColumnPredicate* predicate) -> bool {
        std::vector<std::string> subfield{};
        auto res = _try_to_rewrite_subfield_expr(&pool, predicate, &subfield);
        // rewrite failed, always return true, select all
        RETURN_IF(!res.ok(), false);

        ColumnPredicate* rewritten_subfield_predicate = res.value();
        pool.add(rewritten_subfield_predicate);
        const auto root =
                down_cast<ColumnExprPredicate*>(rewritten_subfield_predicate)->get_expr_ctxs().front()->root();
        if (root->op() != TExprOpcode::EQ) {
            return false;
        }
        if (!root->get_child(1)->is_literal()) {
            return false;
        }
        auto val = down_cast<const VectorizedLiteral*>(root->get_child(1))->value();
        if (!val || !val->is_constant()) {
            return false;
        }
        auto val_str = down_cast<const ConstColumn*>(val.get())->data_column()->raw_item_value(0);
        auto t = get_type_info(root->get_child(1)->type().type);
        ColumnPredicate* pred = nullptr;
        pred = new_column_eq_predicate(t, rewritten_subfield_predicate->column_id(), val_str);
        DCHECK(pred != nullptr);
        pool.add(pred);

        const ColumnReader* column_reader = get_child_column_reader(subfield);
        RETURN_IF(column_reader == nullptr, false);
        // make sure ColumnReader is scalar column
        RETURN_IF(column_reader->get_column_parquet_field()->type != ColumnType::SCALAR, false);
        auto ret = column_reader->row_group_bloom_filter({pred}, pred_relation, rg_first_row, rg_num_rows);
        return ret.value_or(false);
    };
    if (predicates.empty()) {
        return false;
    } else if (pred_relation == CompoundNodeType::AND) {
        return std::ranges::any_of(predicates, [&](const auto* pred) { return is_filtered(pred); });
    } else {
        return std::ranges::all_of(predicates, [&](const auto* pred) { return is_filtered(pred); });
    }
}

ColumnReader* StructColumnReader::get_child_column_reader(const std::string& subfield) const {
    auto it = _child_readers.find(subfield);
    if (it == _child_readers.end()) {
        return nullptr;
    } else {
        return it->second.get();
    }
}

ColumnReader* StructColumnReader::get_child_column_reader(const std::vector<std::string>& subfields) const {
    ColumnReader* column_reader = nullptr;
    for (const std::string& subfield : subfields) {
        if (column_reader == nullptr) {
            column_reader = get_child_column_reader(subfield);
        } else {
            const auto* struct_column_reader = down_cast<StructColumnReader*>(column_reader);
            column_reader = struct_column_reader->get_child_column_reader(subfield);
        }

        RETURN_IF(column_reader == nullptr, nullptr);
    }
    return column_reader;
}

// Rewrite ColumnExprPredicate which contains subfield expr and put subfield path into subfield_output
// For example, WHERE col.a.b.c > 5, a.b.c is subfields, we will rewrite it to c > 5
StatusOr<ColumnPredicate*> StructColumnReader::_try_to_rewrite_subfield_expr(
        ObjectPool* pool, const ColumnPredicate* predicate, std::vector<std::string>* subfield_output) const {
    // make sure it's expr predicate
    if (!predicate->is_expr_predicate()) {
        return Status::InternalError("Predicate is not an expression predicate");
    }

    const ColumnExprPredicate* expr_predicate = down_cast<const ColumnExprPredicate*>(predicate);
    const std::vector<ExprContext*>& expr_contexts = expr_predicate->get_expr_ctxs();
    if (expr_contexts.size() != 1) {
        // just defense code, make sure each ColumnExprPredicate has only one ExprContext
        return Status::InternalError("ColumnExprPredicate should has one ExprContext");
    }

    ExprContext* expr_context = expr_contexts[0];
    // Get root_expr like:
    //       OP_CODE(=, <, >, ...)
    //       /                  \
    //   subfield            right expr
    const Expr* root_expr = expr_context->root();
    const std::vector<Expr*>& expr_children = root_expr->children();
    // check there must have two children, and the left one is SubfieldExpr
    if (expr_children.size() != 2 || expr_children[0]->node_type() != TExprNodeType::type::SUBFIELD_EXPR) {
        return Status::InternalError("Invalid pattern for predicate");
    }

    Expr* subfield_expr = expr_children[0];
    Expr* right_expr = expr_children[1];

    // check exprs are monotonic
    if (root_expr->op() != TExprOpcode::type::EQ && !root_expr->is_monotonic()) {
        return Status::InternalError("Predicate's expr is not monotonic");
    } else if (!subfield_expr->is_monotonic() || !right_expr->is_monotonic()) {
        return Status::InternalError("Predicate's expr is not monotonic");
    }

    std::vector<std::vector<std::string>> subfields{};
    int num_subfield = subfield_expr->get_subfields(&subfields);
    if (num_subfield != 1) {
        // must only exist one subfield
        return Status::InternalError("Should have only one subfield path");
    }

    subfield_output->insert(subfield_output->end(), subfields[0].begin(), subfields[0].end());

    // check subfield expr has only one child, and it's a SlotRef
    if (subfield_expr->children().size() != 1 || !subfield_expr->get_child(0)->is_slotref()) {
        return Status::InternalError("Invalid pattern for predicate");
    }

    // extract subfield expr's SlotRef, and copy it
    Expr* new_slot_expr = Expr::copy(pool, subfield_expr->get_child(0));
    Expr* new_right_expr = Expr::copy(pool, right_expr);
    Expr* new_root_expr = root_expr->clone(pool);
    new_root_expr->set_monotonic(true);
    new_root_expr->add_child(new_slot_expr);
    new_root_expr->add_child(new_right_expr);

    const auto rewritten_expr = std::make_unique<ExprContext>(new_root_expr);
    RETURN_IF_ERROR(rewritten_expr->prepare(expr_predicate->runtime_state()));
    RETURN_IF_ERROR(rewritten_expr->open(expr_predicate->runtime_state()));
    return ColumnExprPredicate::make_column_expr_predicate(
            get_type_info(subfield_expr->type().type, subfield_expr->type().precision, subfield_expr->type().scale),
            expr_predicate->column_id(), expr_predicate->runtime_state(), rewritten_expr.get(),
            expr_predicate->slot_desc());
}

// rewrite std::vector<const ColumnPredicate*> src_preds
// If we face EQ ColumnExprPredicates, we have to rewrite it to ColumnExprPredicates <= val AND ColumnExprPredicates >= val
// So we can apply ZoneMap to evaluate.
Status StructColumnReader::_rewrite_column_expr_predicate(ObjectPool* pool,
                                                          const std::vector<const ColumnPredicate*>& src_preds,
                                                          std::vector<const ColumnPredicate*>& dst_preds) const {
    DCHECK(pool != nullptr);

    for (const ColumnPredicate* src_pred : src_preds) {
        // it's not ColumnExprPredicate, don't need to rewrite it
        if (!src_pred->is_expr_predicate()) {
            dst_preds.emplace_back(src_pred);
            continue;
        }

        const ColumnExprPredicate* expr_predicate = down_cast<const ColumnExprPredicate*>(src_pred);
        std::vector<const ColumnExprPredicate*> output;
        RETURN_IF_ERROR(expr_predicate->try_to_rewrite_for_zone_map_filter(pool, &output));
        if (output.empty()) {
            // no rewrite happened, insert the original predicate
            dst_preds.emplace_back(src_pred);
        } else {
            // insert rewritten predicates
            dst_preds.insert(dst_preds.end(), output.begin(), output.end());
        }
    }
    return Status::OK();
}

void StructColumnReader::_handle_null_rows(uint8_t* is_nulls, bool* has_null, size_t num_rows) {
    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;
    (*_def_rep_level_child_reader)->get_levels(&def_levels, &rep_levels, &num_levels);

    if (def_levels == nullptr) {
        // If subfields are required, def_levels is nullptr
        *has_null = false;
        return;
    }

    LevelInfo level_info = get_column_parquet_field()->level_info;

    if (rep_levels != nullptr) {
        // It's a RepeatedStoredColumnReader
        size_t rows = 0;
        for (size_t i = 0; i < num_levels; i++) {
            if (def_levels[i] < level_info.immediate_repeated_ancestor_def_level ||
                rep_levels[i] > level_info.max_rep_level) {
                continue;
            }

            // Start for a new row
            if (def_levels[i] >= level_info.max_def_level) {
                is_nulls[rows] = 0;
            } else {
                is_nulls[rows] = 1;
                *has_null = true;
            }
            rows++;
        }
        DCHECK_EQ(num_rows, rows);
    } else {
        // For OptionalStoredColumnReader, num_levels is equal to num_rows
        DCHECK(num_rows == num_levels);
        for (size_t i = 0; i < num_levels; i++) {
            if (def_levels[i] >= level_info.max_def_level) {
                is_nulls[i] = 0;
            } else {
                is_nulls[i] = 1;
                *has_null = true;
            }
        }
    }
}

// ==================================================================
// VariantColumnReader
// ==================================================================

static Status _prepare_object_presence(ObjectPresenceSource* source) {
    if (source == nullptr || source->reader == nullptr) {
        return Status::OK();
    }
    RETURN_IF_ERROR(source->reader->prepare());
    // The levels are the whole point of this reader, whatever the rest of the query needs.
    source->reader->set_need_parse_levels(true);
    return Status::OK();
}

// Reads the presence leaf of one object group for this batch and derives which rows hold the group. It stays empty
// (no row is present) when the leaf has no definition levels: nothing above it is optional, so it cannot tell.
static Status _read_object_presence(const Range<uint64_t>& range, const Filter* filter, ObjectPresenceSource* source) {
    if (source == nullptr || source->reader == nullptr) {
        return Status::OK();
    }
    source->present.clear();
    ColumnPtr leaf_column = ColumnHelper::create_column(*source->read_type, true);
    RETURN_IF_ERROR(source->reader->read_range(range, filter, leaf_column));
    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;
    source->reader->get_levels(&def_levels, &rep_levels, &num_levels);
    if (def_levels == nullptr) {
        return Status::OK();
    }
    if (rep_levels != nullptr || num_levels != leaf_column->size()) {
        return Status::InternalError(
                strings::Substitute("variant object presence leaf has $0 levels for $1 rows (repeated=$2)", num_levels,
                                    leaf_column->size(), rep_levels != nullptr));
    }
    source->present.resize(num_levels);
    for (size_t i = 0; i < num_levels; ++i) {
        source->present[i] = def_levels[i] >= source->group_def_level ? 1 : 0;
    }
    return Status::OK();
}

static Status _prepare_shredded_field_node(ShreddedFieldNode* node) {
    if (node == nullptr) {
        return Status::InvalidArgument("node should not be null");
    }
    RETURN_IF_ERROR(_prepare_object_presence(node->presence.get()));
    if (node->value_reader != nullptr) {
        RETURN_IF_ERROR(node->value_reader->prepare());
    }
    if (node->typed_value_reader != nullptr) {
        RETURN_IF_ERROR(node->typed_value_reader->prepare());
    }
    if (node->array_element_value_reader != nullptr) {
        RETURN_IF_ERROR(node->array_element_value_reader->prepare());
    }
    for (auto& child : node->children) {
        RETURN_IF_ERROR(_prepare_shredded_field_node(&child));
    }
    return Status::OK();
}

// Returns true when the subtree rooted at `node` overlaps with at least one requested path,
// meaning we must recurse into it. Two overlap conditions:
//   1. node is an ancestor-or-equal of a requested path  → must descend to reach the leaf.
//   2. a requested path is an ancestor-or-equal of node  → the request covers this entire subtree.
// When no requested_paths are given (nullptr), all nodes are visited.
static bool _should_read_shredded_field_node(const ShreddedFieldNode& node,
                                             const std::vector<VariantPath>* requested_paths) {
    if (requested_paths == nullptr) {
        return true;
    }
    for (const auto& path : *requested_paths) {
        if (node.parsed_full_path.is_ancestor_or_same(path) || path.is_ancestor_or_same(node.parsed_full_path)) {
            return true;
        }
    }
    return false;
}

// Returns true when `node` has a shredded child at the segment of `path` just below `node`.
// Requires node.parsed_full_path to be a strict prefix of `path`.
static bool _has_child_on_path(const ShreddedFieldNode& node, const VariantPath& path) {
    const VariantSegment& seg = path.segments[node.parsed_full_path.segments.size()];
    if (!seg.is_object()) {
        return false;
    }
    for (const auto& child : node.children) {
        if (child.name == seg.key) {
            return true;
        }
    }
    return false;
}

// Returns true when the node's own columns (value / typed_value / array_element_value) should
// be read from disk. "Visiting" a node is not the same as reading its columns:
//   - Ancestor nodes must be visited so recursion can reach the requested leaves, but their
//     own columns are skipped unless a requested path points at or above the node itself.
//   - ARRAY nodes are the exception: their offset columns are required by child readers even
//     when the request targets a deeper descendant, so they are always read when visited.
static bool _should_read_shredded_field_node_columns(const ShreddedFieldNode& node,
                                                     const std::vector<VariantPath>* requested_paths) {
    if (requested_paths == nullptr) {
        return true;
    }
    for (const auto& path : *requested_paths) {
        // The requested path covers this node (path is ancestor-or-equal): read columns.
        if (path.is_ancestor_or_same(node.parsed_full_path)) {
            return true;
        }
        // ARRAY node: its offsets are needed by child readers even when the request targets
        // a deeper descendant, so read whenever the node is an ancestor of a requested path.
        if (node.kind == ShreddedFieldNode::Kind::ARRAY && node.parsed_full_path.is_ancestor_or_same(path)) {
            return true;
        }
        // The request targets a descendant that is not shredded below this node: it can only live in
        // this node's residual `value`, so the node must be read to rebuild it.
        if (node.parsed_full_path.is_strict_prefix_of(path) && !_has_child_on_path(node, path)) {
            return true;
        }
    }
    return false;
}

// Requested paths to use for the children of `node`. The children of an ARRAY node describe the array elements
// with element-relative paths (e.g. "count" under "events"), which cannot be matched against row-level requested
// paths; whenever the array itself is read, every element child is needed to rebuild its elements.
static const std::vector<VariantPath>* _child_requested_paths(const ShreddedFieldNode& node, bool read_node_columns,
                                                              const std::vector<VariantPath>* requested_paths) {
    if (node.kind == ShreddedFieldNode::Kind::ARRAY && read_node_columns) {
        return nullptr;
    }
    return requested_paths;
}

static bool _column_chunk_all_null(const ColumnReader* reader) {
    if (reader == nullptr) {
        return false;
    }
    const tparquet::ColumnChunk* chunk_meta = reader->get_chunk_metadata();
    if (chunk_meta == nullptr || !chunk_meta->meta_data.__isset.statistics ||
        !chunk_meta->meta_data.statistics.__isset.null_count) {
        return false;
    }
    return chunk_meta->meta_data.statistics.null_count == chunk_meta->meta_data.num_values;
}

static bool _column_chunk_all_null_for_num_rows(const ColumnReader* reader, uint64_t num_rows) {
    if (reader == nullptr) {
        return false;
    }
    const tparquet::ColumnChunk* chunk_meta = reader->get_chunk_metadata();
    if (chunk_meta == nullptr || !chunk_meta->meta_data.__isset.statistics ||
        !chunk_meta->meta_data.statistics.__isset.null_count) {
        return false;
    }
    return chunk_meta->meta_data.statistics.null_count == static_cast<int64_t>(num_rows);
}

static bool _column_chunk_has_no_null(const ColumnReader* reader) {
    if (reader == nullptr) {
        return false;
    }
    const tparquet::ColumnChunk* chunk_meta = reader->get_chunk_metadata();
    if (chunk_meta == nullptr || !chunk_meta->meta_data.__isset.statistics ||
        !chunk_meta->meta_data.statistics.__isset.null_count) {
        return false;
    }
    return chunk_meta->meta_data.statistics.null_count == 0;
}

static bool _requested_paths_are_scalar_typed_leaves(const std::vector<ShreddedFieldNode>& nodes,
                                                     const std::vector<VariantPath>& requested_paths) {
    if (requested_paths.empty()) {
        return false;
    }
    for (const auto& path : requested_paths) {
        const ShreddedFieldNode* node = find_shredded_field_node_for_path(nodes, path);
        if (node == nullptr || node->kind != ShreddedFieldNode::Kind::SCALAR || node->typed_value_reader == nullptr ||
            node->raw_encoding != ShreddedRawEncoding::NONE) {
            return false;
        }
    }
    return true;
}

static bool _requested_scalar_fallback_values_all_null(const std::vector<ShreddedFieldNode>& nodes,
                                                       const std::vector<VariantPath>& requested_paths) {
    for (const auto& path : requested_paths) {
        const ShreddedFieldNode* node = find_shredded_field_node_for_path(nodes, path);
        if (node == nullptr) {
            return false;
        }
        if (node->value_reader != nullptr && !_column_chunk_all_null(node->value_reader.get())) {
            return false;
        }
    }
    return true;
}

static void _clear_shredded_field_node_columns(ShreddedFieldNode* node) {
    if (node == nullptr) {
        return;
    }
    node->value_column = nullptr;
    node->typed_value_column = nullptr;
    node->array_element_value_column = nullptr;
    if (node->presence != nullptr) {
        node->presence->present.clear();
    }
    for (auto& child : node->children) {
        _clear_shredded_field_node_columns(&child);
    }
}

// The shredding spec requires `value` to be null wherever a scalar `typed_value` is set; only objects may have both.
// Reading such a row would silently let typed_value win and drop `value`, so fail on it. This runs after a node's columns
// are read, so it only inspects data that the query actually uses.
static Status _check_shredded_scalar_node_no_conflict(const ShreddedFieldNode& node) {
    if (node.kind != ShreddedFieldNode::Kind::SCALAR || node.value_column == nullptr ||
        node.typed_value_column == nullptr) {
        return Status::OK();
    }
    const size_t num_rows = node.typed_value_column->size();
    for (size_t row = 0; row < num_rows; ++row) {
        const Column* typed_data = nullptr;
        size_t typed_row = 0;
        if (!ParquetUtils::get_non_null_data_column_and_row(node.typed_value_column.get(), row, &typed_data,
                                                            &typed_row)) {
            continue;
        }
        Slice fallback;
        if (ColumnHelper::get_binary_slice_at(node.value_column.get(), row, &fallback) && fallback.size > 0) {
            return Status::Corruption(strings::Substitute(
                    "invalid shredded VARIANT: value and typed_value are both set for field '$0' at row $1",
                    node.full_path, row));
        }
    }
    return Status::OK();
}

// Whether `node`, or anything below it, holds a value in `row`: its own fallback `value`, a typed value, or an object
// group that is present. An ARRAY node counts by its typed list only: its children are element-indexed.
static bool _shredded_node_has_content(const ShreddedFieldNode& node, size_t row) {
    Slice fallback;
    if (node.value_column != nullptr && ColumnHelper::get_binary_slice_at(node.value_column.get(), row, &fallback) &&
        fallback.size > 0) {
        return true;
    }
    const Column* typed_data = nullptr;
    size_t typed_row = 0;
    if (node.typed_value_column != nullptr &&
        ParquetUtils::get_non_null_data_column_and_row(node.typed_value_column.get(), row, &typed_data, &typed_row)) {
        return true;
    }
    if (node.presence != nullptr && node.presence->is_present(row)) {
        return true;
    }
    if (node.kind == ShreddedFieldNode::Kind::ARRAY) {
        return false;
    }
    for (const auto& child : node.children) {
        if (_shredded_node_has_content(child, row)) {
            return true;
        }
    }
    return false;
}

static bool _has_non_empty_binary(const Column* column, size_t row) {
    Slice slice;
    return column != nullptr && ColumnHelper::get_binary_slice_at(column, row, &slice) && slice.size > 0;
}

// An array element must not have both `value` and a scalar `typed_value`, like any other scalar.
static Status _check_shredded_array_elements_no_conflict(const ShreddedFieldNode& node) {
    if (node.kind != ShreddedFieldNode::Kind::ARRAY || !node.scalar_array_layout ||
        node.typed_value_column == nullptr || node.array_element_value_column == nullptr) {
        return Status::OK();
    }
    const size_t num_rows = node.typed_value_column->size();
    for (size_t row = 0; row < num_rows; ++row) {
        const Column* typed_list = nullptr;
        const Column* value_list = nullptr;
        size_t typed_row = 0;
        size_t value_row = 0;
        if (!ParquetUtils::get_non_null_data_column_and_row(node.typed_value_column.get(), row, &typed_list,
                                                            &typed_row) ||
            !ParquetUtils::get_non_null_data_column_and_row(node.array_element_value_column.get(), row, &value_list,
                                                            &value_row) ||
            !typed_list->is_array() || !value_list->is_array()) {
            continue;
        }
        const auto* typed_array = down_cast<const ArrayColumn*>(typed_list);
        const auto* value_array = down_cast<const ArrayColumn*>(value_list);
        const auto& typed_offsets = typed_array->offsets().get_data();
        const auto& value_offsets = value_array->offsets().get_data();
        const size_t count = std::min<size_t>(typed_offsets[typed_row + 1] - typed_offsets[typed_row],
                                              value_offsets[value_row + 1] - value_offsets[value_row]);
        for (size_t i = 0; i < count; ++i) {
            const Column* typed_data = nullptr;
            size_t typed_element_row = 0;
            if (ParquetUtils::get_non_null_data_column_and_row(typed_array->elements_column().get(),
                                                               typed_offsets[typed_row] + i, &typed_data,
                                                               &typed_element_row) &&
                _has_non_empty_binary(value_array->elements_column().get(), value_offsets[value_row] + i)) {
                return Status::Corruption(strings::Substitute(
                        "invalid shredded VARIANT: value and typed_value are both set for element $0 of '$1' at row $2",
                        i, node.full_path, row));
            }
        }
    }
    return Status::OK();
}

// The `value` of a row that has shredded object fields must be an object (basic type 2) or absent: the fields could
// not be merged into anything else. Rows that have neither the object group nor any field are not concerned.
static bool _variant_value_is_object(const Slice& value) {
    return value.size > 0 && (static_cast<uint8_t>(value.data[0]) & 0x03) == 2;
}

static Status _check_shredded_object_value_is_object(const ShreddedFieldNode& node) {
    if (node.kind == ShreddedFieldNode::Kind::ARRAY || node.children.empty() || node.value_column == nullptr) {
        return Status::OK();
    }
    const size_t num_rows = node.value_column->size();
    for (size_t row = 0; row < num_rows; ++row) {
        Slice value;
        if (!ColumnHelper::get_binary_slice_at(node.value_column.get(), row, &value) || value.size == 0 ||
            _variant_value_is_object(value)) {
            continue;
        }
        bool has_fields = node.presence != nullptr && node.presence->is_present(row);
        for (const auto& child : node.children) {
            has_fields = has_fields || _shredded_node_has_content(child, row);
        }
        if (has_fields) {
            return Status::Corruption(strings::Substitute(
                    "invalid shredded VARIANT: non-object value with shredded fields for '$0' at row $1",
                    node.full_path, row));
        }
    }
    return Status::OK();
}

// The same rules for the top level of the variant, where `value` is a column of the variant group: a scalar or array
// typed_value excludes `value`, and an object typed_value only goes with an object `value`.
static Status _check_root_value_conflicts(const BinaryColumn* value_column, ImmutableNullData value_nulls,
                                          const Column* root_typed_value_column,
                                          const std::vector<ShreddedFieldNode>& shredded_fields,
                                          const ObjectPresenceSource* root_presence) {
    const size_t num_rows = value_column->size();
    for (size_t row = 0; row < num_rows; ++row) {
        if (value_nulls[row] || value_column->get_slice(row).size == 0) {
            continue;
        }
        const Column* typed_data = nullptr;
        size_t typed_row = 0;
        if (root_typed_value_column != nullptr &&
            ParquetUtils::get_non_null_data_column_and_row(root_typed_value_column, row, &typed_data, &typed_row)) {
            return Status::Corruption(strings::Substitute(
                    "invalid shredded VARIANT: value and typed_value are both set at the top level at row $0", row));
        }
        if (_variant_value_is_object(value_column->get_slice(row))) {
            continue;
        }
        // A present root object group counts even when every field is null: the value is then an empty object.
        bool has_fields = root_presence != nullptr && root_presence->is_present(row);
        for (const auto& node : shredded_fields) {
            has_fields = has_fields || _shredded_node_has_content(node, row);
        }
        if (has_fields) {
            return Status::Corruption(strings::Substitute(
                    "invalid shredded VARIANT: non-object value with shredded fields at the top level at row $0", row));
        }
    }
    return Status::OK();
}

static Status _read_shredded_field_node(const Range<uint64_t>& range, const Filter* filter, ShreddedFieldNode* node,
                                        const std::vector<VariantPath>* requested_paths) {
    if (node == nullptr) {
        return Status::InvalidArgument("node should not be null");
    }
    if (!_should_read_shredded_field_node(*node, requested_paths)) {
        _clear_shredded_field_node_columns(node);
        return Status::OK();
    }
    const bool read_node_columns = _should_read_shredded_field_node_columns(*node, requested_paths);
    if (read_node_columns && node->typed_value_reader != nullptr && !node->unsupported_reason.empty()) {
        return Status::NotSupported(strings::Substitute("$0, path=$1", node->unsupported_reason, node->full_path));
    }
    // All-null fallback `value` has no usable remain payload for any row in this row group.
    // Keep value_column as nullptr so downstream reconstruction treats it the same as
    // "no fallback payload", while still reading typed_value/children normally.
    if (read_node_columns && node->value_reader != nullptr && !_column_chunk_all_null(node->value_reader.get())) {
        node->value_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        RETURN_IF_ERROR(node->value_reader->read_range(range, filter, node->value_column));
    } else {
        node->value_column = nullptr;
    }
    if (read_node_columns && node->typed_value_reader != nullptr) {
        node->typed_value_column = ColumnHelper::create_column(*node->typed_value_read_type, true);
        RETURN_IF_ERROR(node->typed_value_reader->read_range(range, filter, node->typed_value_column));
    } else {
        node->typed_value_column = nullptr;
    }
    if (read_node_columns && node->array_element_value_reader != nullptr) {
        node->array_element_value_column = ColumnHelper::create_column(array_varbinary_type_desc(), true);
        RETURN_IF_ERROR(node->array_element_value_reader->read_range(range, filter, node->array_element_value_column));
    } else {
        node->array_element_value_column = nullptr;
    }
    // Sanity check: value and typed_value columns must have the same number of rows.
    // A mismatch indicates a corrupted file or a filter/range application bug.
    if (node->value_column != nullptr && node->typed_value_column != nullptr &&
        node->value_column->size() != node->typed_value_column->size()) {
        return Status::InternalError(
                strings::Substitute("shredded field '$0': value_column size $1 != typed_value_column size $2",
                                    node->name, node->value_column->size(), node->typed_value_column->size()));
    }
    if (node->typed_value_column != nullptr && node->array_element_value_column != nullptr &&
        node->typed_value_column->size() != node->array_element_value_column->size()) {
        return Status::InternalError(strings::Substitute(
                "shredded field '$0': typed_value_column size $1 != array_element_value_column size $2", node->name,
                node->typed_value_column->size(), node->array_element_value_column->size()));
    }
    // Presence only matters when the whole row is rebuilt; a read of chosen paths skips the extra column.
    if (requested_paths == nullptr) {
        RETURN_IF_ERROR(_read_object_presence(range, filter, node->presence.get()));
    } else if (node->presence != nullptr) {
        node->presence->present.clear();
    }
    RETURN_IF_ERROR(_check_shredded_scalar_node_no_conflict(*node));
    RETURN_IF_ERROR(_check_shredded_array_elements_no_conflict(*node));
    const std::vector<VariantPath>* child_requested_paths =
            _child_requested_paths(*node, read_node_columns, requested_paths);
    for (auto& child : node->children) {
        RETURN_IF_ERROR(_read_shredded_field_node(range, filter, &child, child_requested_paths));
    }
    return _check_shredded_object_value_is_object(*node);
}

static void _collect_shredded_field_io_range(const ShreddedFieldNode& node,
                                             std::vector<SharedBufferedInputStream::IORange>* ranges,
                                             int64_t* end_offset, ColumnIOTypeFlags types, bool active,
                                             const std::vector<VariantPath>* requested_paths) {
    if (!_should_read_shredded_field_node(node, requested_paths)) {
        return;
    }
    const bool read_node_columns = _should_read_shredded_field_node_columns(node, requested_paths);
    if (read_node_columns && node.value_reader != nullptr && !_column_chunk_all_null(node.value_reader.get())) {
        node.value_reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    if (read_node_columns && node.typed_value_reader != nullptr) {
        node.typed_value_reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    if (read_node_columns && node.array_element_value_reader != nullptr) {
        node.array_element_value_reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    if (requested_paths == nullptr && node.presence != nullptr && node.presence->reader != nullptr) {
        node.presence->reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    const std::vector<VariantPath>* child_requested_paths =
            _child_requested_paths(node, read_node_columns, requested_paths);
    for (const auto& child : node.children) {
        _collect_shredded_field_io_range(child, ranges, end_offset, types, active, child_requested_paths);
    }
}

static void _select_shredded_field_offset_index(const ShreddedFieldNode& node, const SparseRange<uint64_t>& range,
                                                const uint64_t rg_first_row,
                                                const std::vector<VariantPath>* requested_paths) {
    if (!_should_read_shredded_field_node(node, requested_paths)) {
        return;
    }
    const bool read_node_columns = _should_read_shredded_field_node_columns(node, requested_paths);
    if (read_node_columns && node.value_reader != nullptr && !_column_chunk_all_null(node.value_reader.get())) {
        node.value_reader->select_offset_index(range, rg_first_row);
    }
    if (read_node_columns && node.typed_value_reader != nullptr) {
        node.typed_value_reader->select_offset_index(range, rg_first_row);
    }
    if (read_node_columns && node.array_element_value_reader != nullptr) {
        node.array_element_value_reader->select_offset_index(range, rg_first_row);
    }
    if (requested_paths == nullptr && node.presence != nullptr && node.presence->reader != nullptr) {
        node.presence->reader->select_offset_index(range, rg_first_row);
    }
    const std::vector<VariantPath>* child_requested_paths =
            _child_requested_paths(node, read_node_columns, requested_paths);
    for (const auto& child : node.children) {
        _select_shredded_field_offset_index(child, range, rg_first_row, child_requested_paths);
    }
}

// Maximum nesting depth for mutually-recursive array overlay reconstruction.
// Prevents stack-overflow on pathological / malformed Parquet files where
// typed_value fields nest arrays inside arrays beyond reasonable depth.
static constexpr int kMaxShreddedArrayNestingDepth = 32;

// Returns the first non-null typed_value_column found in the node subtree, or nullptr.
// Used to derive num_rows when base payload is skipped.
static const Column* _find_first_typed_col(const ShreddedFieldNode& node) {
    if (node.typed_value_column != nullptr) return node.typed_value_column.get();
    for (const auto& child : node.children) {
        if (const Column* c = _find_first_typed_col(child); c != nullptr) return c;
    }
    return nullptr;
}

// Collect overlays for one ARRAY element row from shredded child nodes recursively.
// Priority per path: typed scalar value > fallback binary value.
// Failures while encoding/rebuilding typed payloads are treated as hard errors to avoid silently
// dropping shredded data.
static Status _collect_overlays_for_array_element(size_t element_row, const std::vector<ShreddedFieldNode>& nodes,
                                                  std::string_view metadata_raw,
                                                  std::vector<VariantBuilder::Overlay>* overlays, int depth = 0);

// A typed_value read raw is written as the variant primitive of its Parquet logical type: the timestamp kinds keep the
// value and the time zone flag as they are in the file, and a UUID keeps its identity. Anything else goes through the
// column type.
static StatusOr<VariantRowValue> _encode_typed_scalar(ShreddedRawEncoding encoding, const TypeDescriptor& read_type,
                                                      const std::string& path, const Datum& datum) {
    VariantType type = VariantType::NULL_TYPE;
    switch (encoding) {
    case ShreddedRawEncoding::NONE:
        return VariantEncoder::encode_datum(datum, read_type);
    case ShreddedRawEncoding::TIMESTAMP_TZ_MICROS:
        type = VariantType::TIMESTAMP_TZ;
        break;
    case ShreddedRawEncoding::TIMESTAMP_NTZ_MICROS:
        type = VariantType::TIMESTAMP_NTZ;
        break;
    case ShreddedRawEncoding::TIMESTAMP_TZ_NANOS:
        type = VariantType::TIMESTAMP_TZ_NANOS;
        break;
    case ShreddedRawEncoding::TIMESTAMP_NTZ_NANOS:
        type = VariantType::TIMESTAMP_NTZ_NANOS;
        break;
    case ShreddedRawEncoding::TIME_NTZ_MICROS:
        type = VariantType::TIME_NTZ;
        break;
    case ShreddedRawEncoding::UUID:
        type = VariantType::UUID;
        break;
    }
    std::string value(1, static_cast<char>(static_cast<uint8_t>(type) << VariantValue::kValueHeaderBitShift));
    if (encoding == ShreddedRawEncoding::UUID) {
        const Slice bytes = datum.get_slice();
        if (bytes.size != 16) {
            return Status::Corruption(
                    strings::Substitute("shredded UUID '$0' has $1 bytes, expected 16", path, bytes.size));
        }
        value.append(bytes.data, bytes.size);
    } else {
        const int64_t raw = datum.get_int64();
        for (int shift = 0; shift < 64; shift += 8) {
            value.push_back(static_cast<char>((static_cast<uint64_t>(raw) >> shift) & 0xff));
        }
    }
    static constexpr char kEmptyDictionary[] = {0x01, 0x00, 0x00};
    return VariantRowValue::create(std::string_view(kEmptyDictionary, sizeof(kEmptyDictionary)), value);
}

// Object fields that a shredded field owns. When a key is both in the `value` residual and a shredded field, the
// shredded field wins whether or not it has a value in the row (the Iceberg reader removes the key when the shredded
// field is missing). The fields are removed from the object bytes without touching the metadata dictionary, so the
// field ids of the others, and the fallback values of the same row, stay valid.
using ShreddedNameSet = std::unordered_set<std::string_view>;

static void _collect_shredded_names(const std::vector<ShreddedFieldNode>& nodes, ShreddedNameSet* names) {
    for (const auto& node : nodes) {
        names->insert(node.name);
    }
}

// The names to look up, either as a prebuilt set (reused for a whole batch) or straight from the shredded children,
// which allocates nothing and is meant for the few children of a nested object.
class ShreddedNames {
public:
    ShreddedNames(const ShreddedNameSet& set) : _set(&set) {}
    ShreddedNames(const std::vector<ShreddedFieldNode>& nodes) : _nodes(&nodes) {}

    bool empty() const { return _set != nullptr ? _set->empty() : _nodes->empty(); }

    bool contains(std::string_view name) const {
        if (_set != nullptr) {
            return _set->count(name) > 0;
        }
        return std::any_of(_nodes->begin(), _nodes->end(),
                           [&](const ShreddedFieldNode& node) { return node.name == name; });
    }

private:
    const ShreddedNameSet* _set = nullptr;
    const std::vector<ShreddedFieldNode>* _nodes = nullptr;
};

static void _write_little_endian(std::string* out, uint64_t value, size_t size) {
    for (size_t i = 0; i < size; ++i) {
        out->push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
}

// True when the object `value_raw` has a field named in `names`. Reads only: no allocation and no copy, and it stops at the
// first such field.
static StatusOr<bool> _has_object_field_named(std::string_view metadata_raw, std::string_view value_raw,
                                              const ShreddedNames& names) {
    if (names.empty() || value_raw.empty() || (static_cast<uint8_t>(value_raw[0]) & 0x03) != 2) {
        return false;
    }
    const VariantRowRef row(metadata_raw, value_raw);
    ASSIGN_OR_RETURN(const VariantObjectInfo info, row.get_value().get_object_info());
    for (uint32_t i = 0; i < info.num_elements; ++i) {
        const uint32_t id = VariantUtil::read_little_endian_unsigned32(
                value_raw.data() + info.id_start_offset + static_cast<size_t>(i) * info.id_size, info.id_size);
        ASSIGN_OR_RETURN(const std::string_view key, row.get_metadata().get_key(id));
        if (names.contains(key)) {
            return true;
        }
    }
    return false;
}

// Copies `value_raw` without the fields named in `names` into `out`. Returns false, and leaves `out` alone, when it
// is not an object or has none of them.
static StatusOr<bool> _remove_object_fields(std::string_view metadata_raw, std::string_view value_raw,
                                            const ShreddedNames& names, std::string* out) {
    if (names.empty() || value_raw.empty() || (static_cast<uint8_t>(value_raw[0]) & 0x03) != 2) {
        return false;
    }
    const VariantRowRef row(metadata_raw, value_raw);
    ASSIGN_OR_RETURN(const VariantObjectInfo info, row.get_value().get_object_info());
    // The drop list is allocated only once a field is dropped.
    std::vector<bool> drop;
    size_t dropped = 0;
    for (uint32_t i = 0; i < info.num_elements; ++i) {
        const uint32_t id = VariantUtil::read_little_endian_unsigned32(
                value_raw.data() + info.id_start_offset + static_cast<size_t>(i) * info.id_size, info.id_size);
        ASSIGN_OR_RETURN(const std::string_view key, row.get_metadata().get_key(id));
        if (names.contains(key)) {
            if (drop.empty()) {
                drop.assign(info.num_elements, false);
            }
            drop[i] = true;
            ++dropped;
        }
    }
    if (dropped == 0) {
        return false;
    }

    // The value of a field spans from its offset to the next offset above it: the offsets follow the order of the
    // names, which is not always the order of the values. The offsets are 32-bit values of an untrusted file, so every
    // position is computed and compared as a size_t, never as a sum of 32-bit values that can wrap.
    if (info.data_start_offset > value_raw.size()) {
        return Status::Corruption("variant object data starts after its end");
    }
    const size_t data_size = value_raw.size() - info.data_start_offset;
    std::vector<uint32_t> offsets(static_cast<size_t>(info.num_elements) + 1);
    for (size_t i = 0; i < offsets.size(); ++i) {
        offsets[i] = VariantUtil::read_little_endian_unsigned32(
                value_raw.data() + info.offset_start_offset + i * info.offset_size, info.offset_size);
    }
    std::vector<uint32_t> ascending(offsets);
    std::sort(ascending.begin(), ascending.end());

    std::string ids;
    std::string new_offsets;
    std::string data;
    uint32_t kept = 0;
    for (uint32_t i = 0; i < info.num_elements; ++i) {
        if (drop[i]) {
            continue;
        }
        const size_t begin = offsets[i];
        if (begin >= data_size) {
            return Status::Corruption("variant object field offset is out of bounds");
        }
        const auto next = std::upper_bound(ascending.begin(), ascending.end(), offsets[i]);
        if (next == ascending.end() || static_cast<size_t>(*next) > data_size) {
            return Status::Corruption("variant object field offsets are out of bounds");
        }
        _write_little_endian(&new_offsets, data.size(), info.offset_size);
        ids.append(value_raw.data() + info.id_start_offset + static_cast<size_t>(i) * info.id_size, info.id_size);
        data.append(value_raw.data() + info.data_start_offset + begin, static_cast<size_t>(*next) - begin);
        ++kept;
    }
    _write_little_endian(&new_offsets, data.size(), info.offset_size);

    // The header byte keeps the sizes of the ids and offsets and the width of the field count.
    out->clear();
    out->push_back(value_raw[0]);
    _write_little_endian(out, kept, info.id_start_offset - 1);
    out->append(ids);
    out->append(new_offsets);
    out->append(data);
    return true;
}

// The elements of an array that no special layout covers (an array of arrays) are read by a plain reader as nested
// STRUCT<value, typed_value> data. The functions below apply the shredding rules to that data, group by group.
static int _type_field_index(const TypeDescriptor& type, std::string_view name) {
    for (size_t i = 0; i < type.field_names.size(); ++i) {
        if (type.field_names[i] == name) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

static bool _is_shredded_group_type(const TypeDescriptor& type) {
    return type.type == TYPE_STRUCT && _type_field_index(type, "typed_value") >= 0;
}

static StatusOr<std::optional<VariantRowValue>> _resolve_shredded_group(const Datum& group, const TypeDescriptor& type,
                                                                        std::string_view metadata_raw, int depth) {
    if (depth > kMaxShreddedArrayNestingDepth) {
        return Status::ResourceBusy("shredded array nesting depth limit exceeded");
    }
    if (group.is_null()) {
        return std::optional<VariantRowValue>();
    }
    const auto& fields = group.get_struct();
    const int value_index = _type_field_index(type, "value");
    const int typed_index = _type_field_index(type, "typed_value");
    const bool has_value =
            value_index >= 0 && !fields[value_index].is_null() && fields[value_index].get_slice().size > 0;
    if (typed_index >= 0 && !fields[typed_index].is_null()) {
        const Datum& typed = fields[typed_index];
        const TypeDescriptor& typed_type = type.children[typed_index];
        if (typed_type.type == TYPE_ARRAY) {
            const TypeDescriptor& element_type = typed_type.children[0];
            VariantArrayBuilder builder;
            for (const Datum& element : typed.get_array()) {
                if (!_is_shredded_group_type(element_type)) {
                    ASSIGN_OR_RETURN(auto encoded, VariantEncoder::encode_datum(element, element_type));
                    builder.add(std::move(encoded));
                    continue;
                }
                ASSIGN_OR_RETURN(auto resolved,
                                 _resolve_shredded_group(element, element_type, metadata_raw, depth + 1));
                if (resolved.has_value()) {
                    builder.add(std::move(*resolved));
                } else {
                    builder.add_null();
                }
            }
            ASSIGN_OR_RETURN(auto built, builder.build());
            return std::optional<VariantRowValue>(std::move(built));
        }
        if (typed_type.type == TYPE_STRUCT) {
            std::optional<VariantRowRef> base;
            if (has_value) {
                const Slice residual = fields[value_index].get_slice();
                base.emplace(metadata_raw, std::string_view(residual.data, residual.size));
            }
            std::vector<VariantBuilder::Overlay> overlays;
            const auto& object_fields = typed.get_struct();
            for (size_t i = 0; i < typed_type.field_names.size(); ++i) {
                ASSIGN_OR_RETURN(auto child, _resolve_shredded_group(object_fields[i], typed_type.children[i],
                                                                     metadata_raw, depth + 1));
                if (child.has_value()) {
                    VariantPath path;
                    path.segments.emplace_back(VariantSegment::make_object(typed_type.field_names[i]));
                    overlays.emplace_back(VariantBuilder::Overlay{.path = std::move(path), .value = std::move(*child)});
                }
            }
            if (overlays.empty() && !base.has_value()) {
                // A present object with no fields is `{}`.
                static constexpr char kMetadata[] = {0x01, 0x00, 0x00};
                static constexpr char kValue[] = {0x02, 0x00, 0x00};
                ASSIGN_OR_RETURN(auto empty_object,
                                 VariantRowValue::create(std::string_view(kMetadata, 3), std::string_view(kValue, 3)));
                return std::optional<VariantRowValue>(std::move(empty_object));
            }
            ASSIGN_OR_RETURN(auto built, VariantBuilder::build_row_from_overlays(base, std::move(overlays)));
            return std::optional<VariantRowValue>(std::move(built));
        }
        ASSIGN_OR_RETURN(auto encoded, VariantEncoder::encode_datum(typed, typed_type));
        return std::optional<VariantRowValue>(std::move(encoded));
    }
    if (has_value) {
        const Slice bytes = fields[value_index].get_slice();
        return std::optional<VariantRowValue>(VariantRowValue(metadata_raw, std::string_view(bytes.data, bytes.size)));
    }
    return std::optional<VariantRowValue>();
}

// Rebuild one ARRAY value for `row` by merging:
// 1) typed array elements (and their child overlays), and
// 2) fallback base array binary from remain column when present.
// Missing elements are filled with null to keep array positions stable.
//
// Layout distinction:
// - ARRAY with shredded children: Each array element may contain shredded sub-paths (e.g., array of objects
//   with shredded fields). We collect overlays per element and use VariantBuilder to reconstruct.
// - ARRAY without children (fully-typed scalar array): The typed_value_column holds the array data directly,
//   with no shredded sub-paths. We extract elements directly from the typed array's elements_column.
// `node_value` is the node's own `value` for this row, or nullopt when it has none. It cannot be told apart by its
// bytes: a variant null (a JSON null at the array path) has the same bytes as VariantValue::kEmptyValue.
static StatusOr<std::optional<VariantRowValue>> _rebuild_array_overlay(size_t row, const ShreddedFieldNode& array_node,
                                                                       std::string_view metadata_raw,
                                                                       std::optional<std::string_view> node_value,
                                                                       int depth = 0) {
    const std::string_view base_array_raw = node_value.value_or(VariantValue::kEmptyValue);
    if (depth > kMaxShreddedArrayNestingDepth) {
        LOG(WARNING) << "variant shredded array nesting depth exceeded limit (" << kMaxShreddedArrayNestingDepth
                     << ") at path='" << array_node.full_path << "'";
        return Status::ResourceBusy("shredded array nesting depth limit exceeded");
    }
    const Column* typed_col = nullptr;
    size_t typed_row = 0;
    if (!ParquetUtils::get_non_null_data_column_and_row(array_node.typed_value_column.get(), row, &typed_col,
                                                        &typed_row) ||
        !typed_col->is_array()) {
        if (node_value.has_value()) {
            return std::optional<VariantRowValue>(VariantRowValue(metadata_raw, *node_value));
        }
        return std::nullopt;
    }
    const auto* typed_array = down_cast<const ArrayColumn*>(typed_col);
    const auto& typed_offsets = typed_array->offsets().get_data();
    const uint32_t typed_begin = typed_offsets[typed_row];
    const uint32_t typed_end = typed_offsets[typed_row + 1];
    const uint32_t typed_count = typed_end - typed_begin;

    VariantRowRef base_row(metadata_raw, base_array_raw);
    VariantValue base_value = base_row.get_value();
    uint32_t base_count = 0;
    if (base_value.type() == VariantType::ARRAY) {
        auto n = base_value.num_elements();
        if (n.ok()) {
            base_count = n.value();
        }
    }
    const uint32_t total_elements = std::max<uint32_t>(typed_count, base_count);

    VariantArrayBuilder array_builder;

    // Two distinct reconstruction paths based on whether shredded children exist.
    if (!array_node.children.empty()) {
        // Path 1: Array with shredded children (e.g., array of objects with shredded sub-paths).
        // Each element may have overlays from child nodes. We collect overlays per element
        // and use VariantBuilder to merge with fallback base elements.
        //
        // There are two possible sources for the per-element base object here:
        // 1. outer array `value` binary (`base_array_raw`) if the whole array kept a fallback payload
        // 2. rewritten typed_value reader as ARRAY<VARBINARY>, where each typed element is actually
        //    `list.element.value` from the object-array layout
        //
        // The second source is the important special case for array<object> shredding. Once
        // ColumnReaderFactory rewrites the node reader to `element.value`, `typed_count` still
        // describes the array cardinality, but the typed elements are no longer "typed objects";
        // they are the per-element base variant payloads that child overlays should attach to.
        const bool typed_elements_are_variant_binary =
                array_node.typed_value_read_type != nullptr && array_node.typed_value_read_type->type == TYPE_ARRAY &&
                array_node.typed_value_read_type->children.size() == 1 &&
                array_node.typed_value_read_type->children[0].type == TYPE_VARBINARY;
        const Column* typed_elements = typed_array->elements_column().get();
        for (uint32_t i = 0; i < total_elements; ++i) {
            std::optional<VariantRowRef> base_element;
            // Object-array rewrite changes typed_value_reader to ARRAY<VARBINARY> over element.value.
            // In that layout, each typed array element is the base object payload and must be merged
            // with shredded child overlays before consulting the outer array fallback.
            if (typed_elements_are_variant_binary && i < typed_count) {
                Slice typed_element_slice;
                if (ColumnHelper::get_binary_slice_at(typed_elements, typed_begin + i, &typed_element_slice)) {
                    base_element.emplace(std::string_view(metadata_raw),
                                         std::string_view(typed_element_slice.data, typed_element_slice.size));
                }
            }
            if (i < base_count) {
                auto base_element_status = base_value.get_element_at_index(base_row.get_metadata(), i);
                if (!base_element.has_value() && base_element_status.ok()) {
                    base_element.emplace(VariantRowRef::from_variant(base_row.get_metadata(),
                                                                     std::move(base_element_status).value()));
                }
            }

            std::vector<VariantBuilder::Overlay> element_overlays;
            if (i < typed_count) {
                RETURN_IF_ERROR(_collect_overlays_for_array_element(typed_begin + i, array_node.children, metadata_raw,
                                                                    &element_overlays, depth + 1));
            }

            if (!element_overlays.empty() || base_element.has_value()) {
                auto built = VariantBuilder::build_row_from_overlays(base_element, std::move(element_overlays));
                if (!built.ok()) {
                    return built.status().clone_and_prepend(
                            strings::Substitute("rebuild shredded array object element failed, path=$0, index=$1",
                                                array_node.full_path, i));
                }
                array_builder.add(std::move(built).value());
                continue;
            }
            array_builder.add_null();
        }
    } else {
        // Path 2: Fully-typed scalar array without shredded children.
        // Since there are no shredded sub-paths, there are no overlays to collect.
        // We extract array elements directly from the typed array column.
        //
        // Example: A shredded INTEGER array like [1, 2, 3] has:
        //   - typed_value_column holding the array data
        //   - empty children (scalar elements have no sub-paths)
        // In this case, we directly encode each typed array element.
        if (array_node.typed_value_read_type == nullptr || array_node.typed_value_read_type->type != TYPE_ARRAY ||
            array_node.typed_value_read_type->children.empty()) {
            return Status::InternalError("variant shredded array node has no element type descriptor");
        }
        const auto& element_type = array_node.typed_value_read_type->children[0];
        const auto* typed_elements = typed_array->elements_column().get();

        // Scalar-array layout (list.element.{value,typed_value(scalar)}) may carry element-level
        // fallback in element.value even when top-level base array binary is absent.
        // Unlike Path 1 above, there are no child overlays here; element.value is only used when
        // encoding the scalar typed element fails or the typed element is null for a given position.
        uint32_t array_element_begin = 0;
        uint32_t array_element_count = 0;
        const Column* array_element_values = nullptr;
        if (array_node.scalar_array_layout && array_node.array_element_value_column != nullptr) {
            const Column* element_value_col = nullptr;
            size_t element_value_row = 0;
            if (ParquetUtils::get_non_null_data_column_and_row(array_node.array_element_value_column.get(), row,
                                                               &element_value_col, &element_value_row) &&
                element_value_col->is_array()) {
                const auto* element_value_array = down_cast<const ArrayColumn*>(element_value_col);
                const auto& element_value_offsets = element_value_array->offsets().get_data();
                array_element_begin = element_value_offsets[element_value_row];
                array_element_count = element_value_offsets[element_value_row + 1] - array_element_begin;
                array_element_values = element_value_array->elements_column().get();
            }
        }

        const uint32_t total = std::max<uint32_t>(std::max<uint32_t>(typed_count, array_element_count), base_count);
        for (uint32_t i = 0; i < total; ++i) {
            // First, try to use the typed value directly (common case for fully-typed arrays).
            if (i < typed_count) {
                if (_is_shredded_group_type(element_type)) {
                    ASSIGN_OR_RETURN(auto resolved, _resolve_shredded_group(typed_elements->get(typed_begin + i),
                                                                            element_type, metadata_raw, depth + 1));
                    if (resolved.has_value()) {
                        array_builder.add(std::move(*resolved));
                    } else {
                        array_builder.add_null();
                    }
                    continue;
                }
                const Datum typed_datum = typed_elements->get(typed_begin + i);
                // A NULL typed element of a scalar array has no typed value: encoding it would give a variant null and
                // hide the element's own `value`, so it falls through to element.value, the base element and null.
                if (!(array_node.scalar_array_layout && typed_datum.is_null())) {
                    auto element_value = VariantEncoder::encode_datum(typed_datum, element_type);
                    if (element_value.ok()) {
                        array_builder.add(std::move(element_value).value());
                        continue;
                    }
                    return element_value.status().clone_and_prepend(strings::Substitute(
                            "encode shredded array scalar element failed, path=$0, index=$1", array_node.full_path, i));
                }
            }

            // For scalar-array layout, fallback to element.value first.
            if (i < array_element_count && array_element_values != nullptr) {
                Slice array_element_slice;
                if (ColumnHelper::get_binary_slice_at(array_element_values, array_element_begin + i,
                                                      &array_element_slice)) {
                    array_builder.add(
                            VariantRowValue(std::string_view(metadata_raw),
                                            std::string_view(array_element_slice.data, array_element_slice.size)));
                    continue;
                }
            }

            // Fall back to base element if typed value is missing/invalid.
            if (i < base_count) {
                auto base_element_status = base_value.get_element_at_index(base_row.get_metadata(), i);
                if (base_element_status.ok()) {
                    array_builder.add(VariantRowValue::from_variant(base_row.get_metadata(),
                                                                    std::move(base_element_status).value()));
                    continue;
                }
            }

            array_builder.add_null();
        }
    }
    ASSIGN_OR_RETURN(auto built, array_builder.build());
    return std::optional<VariantRowValue>(std::move(built));
}

// Recursive worker used by ARRAY reconstruction to collect per-element overlays.
// It walks child shredded nodes, preferring typed scalar data and using remain-binary slices only when
// typed data is absent for the current row/element.
static Status _collect_overlays_for_array_element(size_t element_row, const std::vector<ShreddedFieldNode>& nodes,
                                                  std::string_view metadata_raw,
                                                  std::vector<VariantBuilder::Overlay>* overlays, int depth) {
    if (overlays == nullptr) {
        return Status::InvalidArgument("variant element overlays output is null");
    }
    if (depth > kMaxShreddedArrayNestingDepth) {
        return Status::ResourceBusy(strings::Substitute(
                "variant shredded array element nesting depth exceeded limit ($0)", kMaxShreddedArrayNestingDepth));
    }
    for (const auto& node : nodes) {
        if (node.kind == ShreddedFieldNode::Kind::SCALAR && node.typed_value_column != nullptr) {
            const Column* typed_col = nullptr;
            size_t typed_row = 0;
            if (ParquetUtils::get_non_null_data_column_and_row(node.typed_value_column.get(), element_row, &typed_col,
                                                               &typed_row)) {
                auto typed_value = _encode_typed_scalar(node.raw_encoding, *node.typed_value_read_type, node.full_path,
                                                        typed_col->get(typed_row));
                if (!typed_value.ok()) {
                    return typed_value.status().clone_and_prepend(strings::Substitute(
                            "encode shredded array element scalar failed, path=$0", node.full_path));
                }
                overlays->emplace_back(VariantBuilder::Overlay{.path = node.parsed_full_path,
                                                               .value = std::move(typed_value).value()});
                continue;
            }
        }

        if (node.kind == ShreddedFieldNode::Kind::ARRAY && node.typed_value_column != nullptr) {
            // Nested array sub-field within an array element (e.g., array-of-objects where
            // one field is itself a shredded array). Reconstruct recursively.
            Slice fallback_slice;
            std::optional<std::string_view> base_value;
            if (ColumnHelper::get_binary_slice_at(node.value_column.get(), element_row, &fallback_slice) &&
                fallback_slice.size > 0) {
                base_value = std::string_view(fallback_slice.data, fallback_slice.size);
            }
            auto array_overlay = _rebuild_array_overlay(element_row, node, metadata_raw, base_value, depth + 1);
            if (!array_overlay.ok()) {
                return array_overlay.status().clone_and_prepend(
                        strings::Substitute("rebuild shredded array element failed, path=$0", node.full_path));
            }
            if (array_overlay.value().has_value()) {
                overlays->emplace_back(VariantBuilder::Overlay{.path = node.parsed_full_path,
                                                               .value = std::move(*array_overlay.value())});
            }
            continue;
        }

        // NONE node (or SCALAR/ARRAY with no typed data): emit fallback binary then recurse children.
        Slice fallback_slice;
        if (ColumnHelper::get_binary_slice_at(node.value_column.get(), element_row, &fallback_slice)) {
            overlays->emplace_back(VariantBuilder::Overlay{
                    .path = node.parsed_full_path,
                    .value = VariantRowValue(std::string_view(metadata_raw),
                                             std::string_view(fallback_slice.data, fallback_slice.size))});
        }
        if (!node.children.empty()) {
            RETURN_IF_ERROR(
                    _collect_overlays_for_array_element(element_row, node.children, metadata_raw, overlays, depth + 1));
        }
    }
    return Status::OK();
}

// ---------------------------------------------------------------------------------------------------------------
// ARRAY nodes as ARRAY<VARIANT> typed columns
//
// An ARRAY node is kept structured instead of being rebuilt into variant binary row by row: its typed column is
// ARRAY<VARIANT> whose elements are a VariantColumn with one row per array element. That element VariantColumn
// mirrors the Parquet layout `LIST<element{value, typed_value}>`:
//   - element typed paths/columns    = the element's shredded children (their typed_value / value columns are
//                                      already element-aligned, so they are reused as typed / fallback columns),
//   - element remain                 = element.value (fields that are not shredded),
//   - element metadata               = the metadata of the row the element belongs to.
// Rows whose value at the array path is not an array keep it in the path's fallback column (the node's `value`).
// ---------------------------------------------------------------------------------------------------------------

static void build_has_typed_value_bitmap(const std::vector<ShreddedFieldNode>& shredded_fields, size_t num_rows,
                                         std::vector<bool>* bitmap);

static bool _is_variant_binary_array_type(const TypeDescriptor* type) {
    return type != nullptr && type->type == TYPE_ARRAY && type->children.size() == 1 &&
           type->children[0].type == TYPE_VARBINARY;
}

// Whether `node` uses a layout that build_array_variant_column() supports: object elements with shredded children
// (typed_value rewritten to ARRAY<VARBINARY> over element.value), or scalar elements (scalar-array layout).
static bool _is_structured_array_node(const ShreddedFieldNode& node) {
    if (node.kind != ShreddedFieldNode::Kind::ARRAY || node.typed_value_read_type == nullptr) {
        return false;
    }
    if (node.scalar_array_layout) {
        return node.children.empty();
    }
    return !node.children.empty() && _is_variant_binary_array_type(node.typed_value_read_type.get());
}

// Splits a nullable column into its data column and null column (nullptr when the column is not nullable).
static const Column* _data_column_and_nulls(const Column* column, const NullColumn** nulls) {
    *nulls = nullptr;
    if (column == nullptr) {
        return nullptr;
    }
    if (column->is_nullable()) {
        const auto* nullable = down_cast<const NullableColumn*>(column);
        *nulls = nullable->null_column().get();
        return nullable->data_column().get();
    }
    return column;
}

static bool _is_null_at(const NullColumn* nulls, size_t row) {
    return nulls != nullptr && nulls->get_data()[row] != 0;
}

static bool _has_non_null_cell(const Column* column) {
    if (column == nullptr || column->empty()) {
        return false;
    }
    if (!column->is_nullable()) {
        return true;
    }
    const auto* nullable = down_cast<const NullableColumn*>(column);
    return !nullable->has_null() || SIMD::count_zero(nullable->null_column_data()) > 0;
}

static StatusOr<ColumnPtr> build_array_variant_column(const ShreddedFieldNode& array_node,
                                                      const std::vector<Slice>& row_metadata, int depth);

// Whether a partially shredded object below `nodes` (not crossing an array) has residual fields in its own `value`
// column. Such a residual cannot be kept next to the typed children without merging it into the element remain,
// which re-encodes the element with its own metadata.
static bool _has_nested_object_residual(const std::vector<ShreddedFieldNode>& nodes) {
    for (const auto& node : nodes) {
        if (node.kind != ShreddedFieldNode::Kind::NONE || node.children.empty()) {
            continue;
        }
        if (_has_non_null_cell(node.value_column.get()) || _has_nested_object_residual(node.children)) {
            return true;
        }
    }
    return false;
}

// Adds the shredded children of an array element as typed paths of the element VariantColumn. Paths are
// element-relative. Nested objects are flattened into their leaves, like top-level bindings.
static Status _collect_element_typed_paths(const std::vector<ShreddedFieldNode>& nodes,
                                           const std::vector<Slice>& element_metadata, int depth,
                                           std::vector<std::string>* paths, std::vector<TypeDescriptor>* types,
                                           MutableColumns* typed_columns, MutableColumns* fallback_columns) {
    const size_t num_elements = element_metadata.size();
    for (const auto& node : nodes) {
        if (node.kind == ShreddedFieldNode::Kind::NONE && !node.children.empty()) {
            RETURN_IF_ERROR(_collect_element_typed_paths(node.children, element_metadata, depth, paths, types,
                                                         typed_columns, fallback_columns));
            continue;
        }
        MutableColumnPtr typed;
        TypeDescriptor type;
        MutableColumnPtr fallback = _has_non_null_cell(node.value_column.get()) ? node.value_column->clone() : nullptr;
        if (node.kind == ShreddedFieldNode::Kind::NONE) {
            // A field without typed_value: its value is kept as variant bytes in the fallback column.
            if (fallback == nullptr) {
                continue;
            }
            type = TypeDescriptor(TYPE_VARIANT);
            typed = ColumnHelper::create_column(type, true);
            typed->append_nulls(num_elements);
        } else if (node.typed_value_column == nullptr) {
            continue;
        } else if (node.kind == ShreddedFieldNode::Kind::SCALAR && node.raw_encoding == ShreddedRawEncoding::NONE) {
            type = *node.typed_value_read_type;
            typed = node.typed_value_column->clone();
        } else if (_is_structured_array_node(node)) {
            type = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
            ASSIGN_OR_RETURN(auto nested, build_array_variant_column(node, element_metadata, depth + 1));
            typed = nested->clone();
        } else {
            // Unsupported nested array layout, or a scalar stored in a raw encoding (timestamp, TIME, UUID) that is
            // not readable as its column type: keep it as a VARIANT path rebuilt per element.
            type = TypeDescriptor(TYPE_VARIANT);
            typed = ColumnHelper::create_column(type, true);
            for (size_t e = 0; e < num_elements; ++e) {
                const std::string_view metadata(element_metadata[e].data, element_metadata[e].size);
                ASSIGN_OR_RETURN(auto value, VariantColumnReader::build_variant_binding_from_node(e, node, metadata));
                if (value.has_value()) {
                    typed->append_datum(Datum(&value.value()));
                } else {
                    typed->append_nulls(1);
                }
            }
            fallback = nullptr; // build_variant_binding_from_node already merged node.value.
        }
        // The element children must have exactly one cell per array element; a mismatch would silently shift
        // values onto other elements.
        if (typed->size() != num_elements || (fallback != nullptr && fallback->size() != num_elements)) {
            return Status::InternalError(strings::Substitute(
                    "variant shredded array element child is not element-aligned, path=$0, elements=$1, typed=$2, "
                    "fallback=$3",
                    node.full_path, num_elements, typed->size(), fallback != nullptr ? fallback->size() : 0));
        }
        paths->emplace_back(node.full_path);
        types->emplace_back(std::move(type));
        typed_columns->emplace_back(std::move(typed));
        fallback_columns->emplace_back(std::move(fallback));
    }
    return Status::OK();
}

// Builds the element VariantColumn of `array_node` for the current batch: one row per element of every row's
// typed array, in order. `row_metadata` holds the metadata of each row the node is aligned with.
static StatusOr<MutableColumnPtr> build_array_element_variant_column(const ShreddedFieldNode& array_node,
                                                                     const ArrayColumn& typed_array,
                                                                     const std::vector<Slice>& row_metadata,
                                                                     int depth) {
    const auto& offsets = typed_array.offsets().get_data();
    const size_t num_rows = typed_array.size();
    const size_t num_elements = offsets[num_rows];
    if (row_metadata.size() < num_rows) {
        return Status::InternalError("variant array rows without metadata");
    }

    std::vector<Slice> element_metadata(num_elements);
    for (size_t row = 0; row < num_rows; ++row) {
        for (uint32_t e = offsets[row]; e < offsets[row + 1]; ++e) {
            element_metadata[e] = row_metadata[row];
        }
    }

    const NullColumn* element_nulls = nullptr;
    const Column* elements = _data_column_and_nulls(typed_array.elements_column().get(), &element_nulls);
    auto metadata_column = BinaryColumn::create();
    auto remain_column = BinaryColumn::create();
    metadata_column->reserve(num_elements);
    remain_column->reserve(num_elements);
    const Slice null_value(VariantValue::kEmptyValue.data(), VariantValue::kEmptyValue.size());

    std::vector<std::string> paths;
    std::vector<TypeDescriptor> types;
    MutableColumns typed_columns;
    MutableColumns fallback_columns;

    if (array_node.scalar_array_layout) {
        // Scalar elements: each element is either a typed scalar or element.value; both become the element remain.
        DCHECK(array_node.typed_value_read_type->type == TYPE_ARRAY);
        const TypeDescriptor& element_type = array_node.typed_value_read_type->children[0];
        const Column* element_values = nullptr;
        const NullColumn* element_value_nulls = nullptr;
        if (array_node.array_element_value_column != nullptr) {
            const NullColumn* value_row_nulls = nullptr;
            const Column* value_array =
                    _data_column_and_nulls(array_node.array_element_value_column.get(), &value_row_nulls);
            // element.value and element.typed_value are siblings in the same LIST element, so their arrays must
            // have the same offsets; otherwise element.value would be read for other elements.
            if (value_array == nullptr || !value_array->is_array() ||
                !std::ranges::equal(down_cast<const ArrayColumn*>(value_array)->offsets().get_data(), offsets)) {
                return Status::InternalError(strings::Substitute(
                        "variant shredded scalar array element.value is not aligned with typed_value, path=$0",
                        array_node.full_path));
            }
            element_values = _data_column_and_nulls(down_cast<const ArrayColumn*>(value_array)->elements_column().get(),
                                                    &element_value_nulls);
        }
        for (size_t e = 0; e < num_elements; ++e) {
            metadata_column->append(element_metadata[e]);
            if (!_is_null_at(element_nulls, e)) {
                ASSIGN_OR_RETURN(auto encoded, VariantEncoder::encode_datum(elements->get(e), element_type));
                // Scalars do not reference the metadata dictionary, so the row metadata decodes them as well.
                const auto raw = encoded.get_value().raw();
                remain_column->append(Slice(raw.data(), raw.size()));
                continue;
            }
            if (element_values != nullptr && !_is_null_at(element_value_nulls, e)) {
                const Slice value = down_cast<const BinaryColumn*>(element_values)->get_slice(e);
                if (value.size > 0) {
                    remain_column->append(value);
                    continue;
                }
            }
            remain_column->append(null_value);
        }
    } else if (_has_nested_object_residual(array_node.children)) {
        // A nested object inside the elements has residual fields: rebuild every element in full (remain only,
        // each with its own metadata). The column type stays ARRAY<VARIANT>; only this batch takes the slow path.
        const auto* element_value_binary = down_cast<const BinaryColumn*>(elements);
        for (size_t e = 0; e < num_elements; ++e) {
            const std::string_view metadata(element_metadata[e].data, element_metadata[e].size);
            std::optional<VariantRowRef> base;
            if (!_is_null_at(element_nulls, e)) {
                const Slice value = element_value_binary->get_slice(e);
                if (value.size > 0) {
                    base.emplace(metadata, std::string_view(value.data, value.size));
                }
            }
            std::vector<VariantBuilder::Overlay> overlays;
            RETURN_IF_ERROR(
                    _collect_overlays_for_array_element(e, array_node.children, metadata, &overlays, depth + 1));
            if (overlays.empty()) {
                metadata_column->append(element_metadata[e]);
                remain_column->append(base.has_value()
                                              ? Slice(base->get_value().raw().data(), base->get_value().raw().size())
                                              : null_value);
                continue;
            }
            ASSIGN_OR_RETURN(auto built, VariantBuilder::build_row_from_overlays(base, std::move(overlays)));
            const auto built_metadata = built.get_metadata().raw();
            const auto built_value = built.get_value().raw();
            metadata_column->append(Slice(built_metadata.data(), built_metadata.size()));
            remain_column->append(Slice(built_value.data(), built_value.size()));
        }
    } else {
        // Object elements: element.value (the rewritten typed array) is the remain; shredded children are typed
        // paths over the same element rows, their `value` columns are the fallback columns.
        std::vector<bool> has_child_payload(num_elements, false);
        build_has_typed_value_bitmap(array_node.children, num_elements, &has_child_payload);
        std::string empty_object;
        VariantEncoder::append_object_container(&empty_object, {}, {}, {});
        const auto* element_value_binary = down_cast<const BinaryColumn*>(elements);
        for (size_t e = 0; e < num_elements; ++e) {
            metadata_column->append(element_metadata[e]);
            Slice base;
            if (!_is_null_at(element_nulls, e)) {
                base = element_value_binary->get_slice(e);
            }
            if (base.size == 0) {
                // No element.value: the element is an object made only of shredded fields, or a null element.
                base = has_child_payload[e] ? Slice(empty_object) : null_value;
            }
            remain_column->append(base);
        }
        RETURN_IF_ERROR(_collect_element_typed_paths(array_node.children, element_metadata, depth, &paths, &types,
                                                     &typed_columns, &fallback_columns));
    }

    auto element_column = VariantColumn::create();
    element_column->set_shredded_columns(std::move(paths), std::move(types), std::move(typed_columns),
                                         std::move(fallback_columns), std::move(metadata_column),
                                         std::move(remain_column));
    return element_column;
}

// Builds the ARRAY<VARIANT> typed column of `array_node` for all rows of the current batch. A row is null when its
// typed array is null (the value is then in the node's `value` column, or missing).
static StatusOr<ColumnPtr> build_array_variant_column(const ShreddedFieldNode& array_node,
                                                      const std::vector<Slice>& row_metadata, int depth) {
    if (depth > kMaxShreddedArrayNestingDepth) {
        return Status::ResourceBusy("shredded array nesting depth limit exceeded");
    }
    const NullColumn* row_nulls = nullptr;
    const Column* typed_data = _data_column_and_nulls(array_node.typed_value_column.get(), &row_nulls);
    if (typed_data == nullptr || !typed_data->is_array()) {
        return Status::InternalError(
                strings::Substitute("variant shredded array node has no typed array, path=$0", array_node.full_path));
    }
    const auto* typed_array = down_cast<const ArrayColumn*>(typed_data);
    ASSIGN_OR_RETURN(auto element_column,
                     build_array_element_variant_column(array_node, *typed_array, row_metadata, depth));
    const size_t num_elements = element_column->size();
    auto elements = NullableColumn::create(std::move(element_column), NullColumn::create(num_elements, 0));
    auto offsets = UInt32Column::create();
    const auto source_offsets = typed_array->offsets().get_data();
    offsets->get_data().assign(source_offsets.begin(), source_offsets.end());
    auto array = ArrayColumn::create(std::move(elements), std::move(offsets));
    auto nulls = NullColumn::create(typed_array->size(), 0);
    if (row_nulls != nullptr) {
        const auto source_nulls = row_nulls->get_data();
        std::copy(source_nulls.begin(), source_nulls.end(), nulls->get_data().begin());
    }
    auto result = NullableColumn::create(std::move(array), std::move(nulls));
    result->update_has_null();
    return result;
}

// Appends one row of an ARRAY binding from the batch column built by build_array_variant_column(): the array to
// `dst_column`, or, when the row's value is not an array, the node's `value` bytes to `fallback_dst`.
static void append_top_array_binding_value(size_t row, const TopBinding& binding, const Column& batch_array_column,
                                           Column* dst_column, Column* fallback_dst) {
    if (!batch_array_column.is_null(row)) {
        dst_column->append(batch_array_column, row, 1);
        if (fallback_dst != nullptr) {
            fallback_dst->append_nulls(1);
        }
        return;
    }
    dst_column->append_nulls(1);
    if (fallback_dst == nullptr) {
        return;
    }
    const Column* value_col = nullptr;
    size_t value_row = 0;
    if (binding.node != nullptr &&
        ParquetUtils::get_non_null_data_column_and_row(binding.node->value_column.get(), row, &value_col, &value_row)) {
        const Slice value = value_col->get(value_row).get_slice();
        if (value.size > 0) {
            fallback_dst->append_datum(Datum(value));
            return;
        }
    }
    fallback_dst->append_nulls(1);
}

StatusOr<ColumnPtr> VariantColumnReader::build_array_binding_column(const ShreddedFieldNode& node,
                                                                    const std::vector<Slice>& row_metadata) {
    return build_array_variant_column(node, row_metadata, 0);
}

void VariantColumnReader::append_array_binding_row(size_t row, const TopBinding& binding,
                                                   const Column& batch_array_column, Column* dst,
                                                   Column* fallback_dst) {
    append_top_array_binding_value(row, binding, batch_array_column, dst, fallback_dst);
}

static StatusOr<VariantPath> make_relative_variant_path(const VariantPath& full_path, size_t prefix_segments);

StatusOr<std::optional<VariantRowValue>> VariantColumnReader::build_variant_binding_from_node(
        size_t row, const ShreddedFieldNode& node, std::string_view metadata_raw) {
    std::optional<VariantRowRef> base;
    if (node.value_column != nullptr) {
        Slice fallback_slice;
        if (ColumnHelper::get_binary_slice_at(node.value_column.get(), row, &fallback_slice) &&
            fallback_slice.size > 0) {
            base.emplace(metadata_raw, std::string_view(fallback_slice.data, fallback_slice.size));
        }
    }

    if (node.kind == ShreddedFieldNode::Kind::SCALAR && node.typed_value_column != nullptr) {
        const Column* typed_col = nullptr;
        size_t typed_row = 0;
        if (ParquetUtils::get_non_null_data_column_and_row(node.typed_value_column.get(), row, &typed_col,
                                                           &typed_row)) {
            auto typed_value = _encode_typed_scalar(node.raw_encoding, *node.typed_value_read_type, node.full_path,
                                                    typed_col->get(typed_row));
            if (!typed_value.ok()) {
                return typed_value.status().clone_and_prepend(
                        strings::Substitute("encode shredded scalar failed, path=$0", node.full_path));
            }
            return std::optional<VariantRowValue>(std::move(typed_value).value());
        }
        if (base.has_value()) {
            auto owned_base = base->to_owned();
            return std::optional<VariantRowValue>(std::move(owned_base));
        }
        return std::optional<VariantRowValue>();
    }

    if (node.kind == ShreddedFieldNode::Kind::ARRAY && node.typed_value_column != nullptr) {
        std::optional<std::string_view> base_value;
        if (base.has_value()) {
            base_value = base->get_value().raw();
        }
        auto array_overlay = _rebuild_array_overlay(row, node, metadata_raw, base_value);
        if (!array_overlay.ok()) {
            return array_overlay.status().clone_and_prepend(
                    strings::Substitute("rebuild shredded array failed, path=$0", node.full_path));
        }
        return array_overlay;
    }

    if (node.children.empty()) {
        if (base.has_value()) {
            auto owned_base = base->to_owned();
            return std::optional<VariantRowValue>(std::move(owned_base));
        }
        return std::optional<VariantRowValue>();
    }

    // A shredded child owns its key: a residual field of the same name is dropped, even when the child has no value.
    std::string pruned_residual;
    if (base.has_value()) {
        const std::string_view residual = base->get_value().raw();
        ASSIGN_OR_RETURN(const bool changed,
                         _remove_object_fields(metadata_raw, residual, node.children, &pruned_residual));
        if (changed) {
            base.emplace(metadata_raw, std::string_view(pruned_residual));
        }
    }

    std::vector<VariantBuilder::Overlay> overlays;
    overlays.reserve(node.children.size() * 2);
    const size_t prefix_segments = node.parsed_full_path.segments.size();
    for (const auto& child : node.children) {
        auto child_value = VariantColumnReader::build_variant_binding_from_node(row, child, metadata_raw);
        if (!child_value.ok()) {
            return child_value.status();
        }
        if (child_value->has_value()) {
            ASSIGN_OR_RETURN(auto relative_path, make_relative_variant_path(child.parsed_full_path, prefix_segments));
            overlays.emplace_back(
                    VariantBuilder::Overlay{.path = std::move(relative_path), .value = std::move(**child_value)});
        }
    }

    if (overlays.empty()) {
        if (base.has_value()) {
            auto owned_base = base->to_owned();
            return std::optional<VariantRowValue>(std::move(owned_base));
        }
        return std::optional<VariantRowValue>();
    }

    ASSIGN_OR_RETURN(auto built, VariantBuilder::build_row_from_overlays(base, std::move(overlays)));
    return std::optional<VariantRowValue>(std::move(built));
}

// Auto-discover binding paths from the shredded_fields tree when no explicit shredded_paths are
// provided.  Stops at ARRAY boundaries (does not recurse into array element children) and at SCALAR
// leaves.  A NONE node whose `value` is non-null in some row of the batch is emitted: it is either a
// fallback-only field, whose data lives only in its own `value`, or a partially shredded object, whose
// non-shredded fields (the residual) live only there. It is bound as a path whose fallback column is that
// `value` (see collect_top_bindings), and its children are still recursed so they keep their own typed
// bindings, e.g. arrays below a partially shredded object stay ARRAY<VARIANT>. The row is rebuilt by
// applying the residual at the object path first and the children on top of it.
// Emitted parents always precede their descendants.
static void collect_all_top_binding_paths(const std::vector<ShreddedFieldNode>& nodes, size_t num_rows,
                                          std::vector<VariantPath>* paths) {
    for (const auto& node : nodes) {
        if (node.kind != ShreddedFieldNode::Kind::NONE) {
            // SCALAR leaf or ARRAY boundary — emit and stop recursing.
            paths->push_back(node.parsed_full_path);
            continue;
        }
        if (ParquetUtils::has_non_null_binary_value(node.value_column.get(), num_rows)) {
            // Fallback-only field or partially shredded object — emit its value as the path's fallback.
            paths->push_back(node.parsed_full_path);
        }
        // Struct-like grouping node — recurse into children.
        collect_all_top_binding_paths(node.children, num_rows, paths);
    }
}

// Guided by shredded_paths: each path maps to SCALAR or VARIANT typed_column entry.
// If a requested path is not found in current file/row-group shredded fields, keep it as VARIANT
// with null node so output typed_columns keep request-shape stability.
// Callers resolve the paths first: in request-all-paths mode they pass the auto-discovered ones.
//
// Accepts pre-parsed VariantPath objects directly to avoid string→VariantPath round-trips.
// Callers must not pass string-form paths.
// `discovered_paths` is true when `shredded_paths` come from collect_all_top_binding_paths: a struct-like (NONE)
// node is then bound to its own `value` only (residual or fallback-only value, as a fallback column), because
// its children are bound separately. For explicitly requested paths the children are not, so such a node is
// rebuilt with its whole subtree into a VARIANT binding.
static void collect_top_bindings(const std::vector<ShreddedFieldNode>& nodes,
                                 const std::vector<VariantPath>& shredded_paths, bool discovered_paths,
                                 std::vector<TopBinding>* out) {
    if (out == nullptr) {
        return;
    }
    // For unshredded columns (no shredded nodes), skip binding collection entirely.
    // Bindings with node==nullptr cause a per-row seek+encode in append_variant_binding_row
    // that writes sub-variants into typed_columns, only for _fill_dst_chunk to read them back
    // and seek again.  For unshredded files, _fill_dst_chunk/_seek_base navigates the path
    // directly from the base payload in one pass, which is both simpler and faster.
    if (nodes.empty()) {
        return;
    }
    for (const auto& path : shredded_paths) {
        // Derive the canonical string form for binding.path (used in error messages).
        // Paths in shredded_paths are object-segment-only (guaranteed by add_path validation),
        // so to_shredded_path() always succeeds here.
        auto path_str_opt = path.to_shredded_path();
        DCHECK(path_str_opt.has_value()) << "shredded path must not contain array segments";
        std::string path_str = path_str_opt.value_or("");

        const ShreddedFieldNode* node = find_shredded_field_node_for_path(nodes, path);
        if (node == nullptr) {
            // Path requested but not shredded in this file/RG: keep requested typed path. When a prefix of
            // it is shredded, the value lives in the residual of the deepest shredded ancestor, so the
            // binding is rebuilt from that node; otherwise it is sought from the top-level payload.
            out->push_back({.kind = TopBinding::Kind::VARIANT,
                            .path = std::move(path_str),
                            .type = variant_type_desc(),
                            .node = find_deepest_shredded_ancestor_for_path(nodes, path),
                            .parsed_path = path});
            continue;
        }
        if (discovered_paths && node->kind == ShreddedFieldNode::Kind::NONE) {
            // Residual of a partially shredded object, or a fallback-only field: a VARIANT path whose typed
            // column stays null and whose fallback column is the node's `value` (see select_materialized_bindings).
            out->push_back({.kind = TopBinding::Kind::SCALAR,
                            .path = std::move(path_str),
                            .type = variant_type_desc(),
                            .node = node,
                            .parsed_path = path});
        } else if (node->kind == ShreddedFieldNode::Kind::SCALAR && node->typed_value_column != nullptr &&
                   node->raw_encoding == ShreddedRawEncoding::NONE) {
            out->push_back({.kind = TopBinding::Kind::SCALAR,
                            .path = std::move(path_str),
                            .type = *node->typed_value_read_type,
                            .node = node,
                            .parsed_path = path});
        } else if (_is_structured_array_node(*node) && node->typed_value_column != nullptr) {
            out->push_back({.kind = TopBinding::Kind::ARRAY,
                            .path = std::move(path_str),
                            .type = TypeDescriptor::create_array_type(variant_type_desc()),
                            .node = node,
                            .parsed_path = path,
                            .with_fallback = _has_non_null_cell(node->value_column.get())});
        } else {
            // Array boundary / struct children / fallback-only: pack as plain VariantColumn.
            out->push_back({.kind = TopBinding::Kind::VARIANT,
                            .path = std::move(path_str),
                            .type = variant_type_desc(),
                            .node = node,
                            .parsed_path = path});
        }
    }
}

// A SCALAR binding keeps its typed column type in every batch. Rows whose value is in the field's `value`
// column instead of `typed_value` (a value that does not fit the shredded type) are carried in the
// VariantColumn fallback column of that path, so the output type of a path is stable across batches.
static std::vector<TopBinding> select_materialized_bindings(const std::vector<TopBinding>& input, size_t num_rows) {
    std::vector<TopBinding> output;
    output.reserve(input.size());
    for (const auto& binding : input) {
        if (binding.kind == TopBinding::Kind::SCALAR) {
            if (binding.node == nullptr) {
                continue;
            }
            VariantScalarMaterializeMode mode =
                    VariantColumnReader::decide_variant_scalar_materialize_mode(binding.node, num_rows);
            if (mode == VariantScalarMaterializeMode::KEEP_SCALAR) {
                // Fully-typed path: keep scalar materialization.
                output.push_back(binding);
            } else if (mode == VariantScalarMaterializeMode::KEEP_SCALAR_WITH_FALLBACK) {
                // Mixed or fallback-only path: keep the scalar type, fallback values go to a fallback column.
                TopBinding fallback_binding = binding;
                fallback_binding.with_fallback = true;
                output.push_back(std::move(fallback_binding));
            } else {
                LOG_EVERY_N(WARNING, 100) << "drop scalar shredded binding due to missing node, path=" << binding.path;
            }
        } else {
            // VARIANT: always include; reconstruction is always valid.
            output.push_back(binding);
        }
    }
    return output;
}

VariantScalarMaterializeMode VariantColumnReader::decide_variant_scalar_materialize_mode(const ShreddedFieldNode* node,
                                                                                         size_t num_rows) {
    if (node == nullptr) {
        return VariantScalarMaterializeMode::DROP;
    }
    const bool has_typed = ParquetUtils::has_non_null_value(node->typed_value_column.get(), num_rows);
    const bool has_fallback = ParquetUtils::has_non_null_binary_value(node->value_column.get(), num_rows);
    if (has_typed && !has_fallback) {
        return VariantScalarMaterializeMode::KEEP_SCALAR;
    }
    if (has_fallback) {
        return VariantScalarMaterializeMode::KEEP_SCALAR_WITH_FALLBACK;
    }
    // Keep all-null scalar bindings to preserve a stable shredded-path shape.
    // append_top_scalar_binding_value() will append null for every row in this batch.
    return VariantScalarMaterializeMode::KEEP_SCALAR;
}

// Appends one row of a SCALAR binding: the typed value to `dst_column`, or, when the row's value is in the
// field's `value` column, those variant bytes to `fallback_dst` (nullptr when the binding has no fallback).
static void append_top_scalar_binding_value(size_t row, const TopBinding& binding, Column* dst_column,
                                            Column* fallback_dst) {
    if (dst_column == nullptr || binding.node == nullptr) {
        return;
    }
    const Column* typed_col = nullptr;
    size_t typed_row = 0;
    if (ParquetUtils::get_non_null_data_column_and_row(binding.node->typed_value_column.get(), row, &typed_col,
                                                       &typed_row)) {
        dst_column->append_datum(typed_col->get(typed_row));
        if (fallback_dst != nullptr) {
            fallback_dst->append_nulls(1);
        }
        return;
    }
    dst_column->append_nulls(1);
    if (fallback_dst == nullptr) {
        return;
    }
    const Column* value_col = nullptr;
    size_t value_row = 0;
    if (ParquetUtils::get_non_null_data_column_and_row(binding.node->value_column.get(), row, &value_col, &value_row)) {
        const Slice value = value_col->get(value_row).get_slice();
        if (value.size > 0) {
            fallback_dst->append_datum(Datum(value));
            return;
        }
    }
    fallback_dst->append_nulls(1);
}

static StatusOr<VariantPath> make_relative_variant_path(const VariantPath& full_path, size_t prefix_segments) {
    if (full_path.segments.size() < prefix_segments) {
        return Status::InternalError("variant overlay path shorter than subtree prefix");
    }
    std::vector<VariantSegment> relative_segments;
    relative_segments.reserve(full_path.segments.size() - prefix_segments);
    for (size_t i = prefix_segments; i < full_path.segments.size(); ++i) {
        relative_segments.emplace_back(full_path.segments[i]);
    }
    return VariantPath(std::move(relative_segments));
}

// Append one row of a VARIANT binding to dst (a NullableColumn<VariantColumn>).
// For shredded bindings, materializes the requested subtree directly from that node.
// For non-shredded bindings (node == nullptr), seeks the requested path from the current row payload.
// dst is kept in object mode (VariantRowValue per entry); no nested typed_columns inside.
Status VariantColumnReader::append_variant_binding_row(size_t row, const TopBinding& binding,
                                                       std::string_view raw_metadata, const VariantRowRef& full_row,
                                                       Column* dst) {
    if (dst == nullptr) return Status::OK();
    auto* nullable = down_cast<NullableColumn*>(dst);
    auto* inner_variant = down_cast<VariantColumn*>(nullable->data_column()->as_mutable_raw_ptr());

    auto append_value = [&](const VariantRowValue& rv) {
        inner_variant->append(rv);
        nullable->null_column_data().emplace_back(0);
    };
    auto append_value_ref = [&](const VariantRowRef& rv) {
        inner_variant->append(rv);
        nullable->null_column_data().emplace_back(0);
    };
    auto append_null = [&]() {
        inner_variant->append_default();
        nullable->null_column_data().emplace_back(1);
        nullable->set_has_null(true);
    };

    if (binding.node != nullptr) {
        auto value = VariantColumnReader::build_variant_binding_from_node(row, *binding.node, raw_metadata);
        if (!value.ok()) {
            return value.status().clone_and_prepend(
                    strings::Substitute("build shredded variant binding failed, path=$0", binding.path));
        }
        if (!value->has_value()) {
            append_null();
            return Status::OK();
        }
        const size_t node_depth = binding.node->parsed_full_path.segments.size();
        if (node_depth < binding.parsed_path.segments.size()) {
            // binding.node is the deepest shredded ancestor of the requested path: seek the rest of the
            // path in the rebuilt ancestor value.
            auto field = VariantPath::seek_view((*value)->as_ref(), binding.parsed_path, node_depth);
            if (!field.ok()) {
                append_null();
                return Status::OK();
            }
            append_value_ref(field.value());
            return Status::OK();
        }
        append_value(**value);
        return Status::OK();
    }

    // Use the pre-parsed path cached in binding (parsed once at binding-build time).
    // Invariant: a non-empty path must have a non-empty parsed_path; if violated the seek
    // would silently return the whole variant root instead of the intended sub-field.
    DCHECK(binding.path.empty() || !binding.parsed_path.segments.empty())
            << "TopBinding has non-empty path but empty parsed_path: path=" << binding.path;
    auto field = VariantPath::seek_view(full_row, binding.parsed_path, 0);
    if (!field.ok()) {
        // Path not found (e.g. type mismatch at intermediate node): treat as missing.
        append_null();
        return Status::OK();
    }
    // Field found — append even if the value is JSON null (basic_type=Null).
    append_value_ref(field.value());
    return Status::OK();
}

// Collect all top-row-indexed typed_value_column and value_column pointers from the shredded field tree.
// A field's value_column holds its fallback or, for a partially shredded object, its residual fields, so a
// row whose only payload is there is still a non-null row.
// ARRAY node children are element-indexed, not row-indexed, so they are excluded.
// The result is used to build the typed-value presence bitmap in a single column-level pass
// rather than per-row tree traversal, which is more cache-friendly.
static void collect_row_typed_value_columns(const std::vector<ShreddedFieldNode>& nodes,
                                            std::vector<const Column*>* out) {
    for (const auto& node : nodes) {
        if (node.typed_value_column != nullptr) {
            out->push_back(node.typed_value_column.get());
        }
        if (node.value_column != nullptr) {
            out->push_back(node.value_column.get());
        }
        // Do not recurse into ARRAY children: they use element-level indices, not row indices.
        if (node.kind != ShreddedFieldNode::Kind::ARRAY) {
            collect_row_typed_value_columns(node.children, out);
        }
    }
}

// Build a per-row bitmap: bitmap[i] = true when at least one typed_value_column or value_column has a
// non-null value at row i.  Uses a column-level scan (cache-friendly) instead of a
// per-row tree traversal, giving O(num_leaf_cols * num_rows) with simple inner loops.
static void build_has_typed_value_bitmap(const std::vector<ShreddedFieldNode>& shredded_fields, size_t num_rows,
                                         std::vector<bool>* bitmap) {
    DCHECK(bitmap != nullptr);
    std::vector<const Column*> typed_cols;
    collect_row_typed_value_columns(shredded_fields, &typed_cols);
    for (const Column* col : typed_cols) {
        if (col == nullptr) continue;
        const Column* data_col = col;
        bool is_const = false;
        if (col->is_constant()) {
            is_const = true;
            data_col = down_cast<const ConstColumn*>(col)->data_column().get();
        }
        if (data_col->is_nullable()) {
            const auto* nullable = down_cast<const NullableColumn*>(data_col);
            if (is_const) {
                // Constant column: single null flag applies to all rows.
                if (!nullable->is_null(0)) {
                    std::fill(bitmap->begin(), bitmap->end(), true);
                    return; // All rows are set; no need to check further columns.
                }
            } else {
                const auto& nulls = nullable->null_column_data();
                for (size_t i = 0; i < num_rows; ++i) {
                    if (!nulls[i]) (*bitmap)[i] = true;
                }
            }
        } else {
            // Non-nullable: every row has a typed value.
            std::fill(bitmap->begin(), bitmap->end(), true);
            return;
        }
    }
}

// Whether the binary `value` column holds a non-empty value in `row`.
static bool _fallback_value_present(const Column* column, size_t row) {
    Slice slice;
    return column != nullptr && ColumnHelper::get_binary_slice_at(column, row, &slice) && slice.size > 0;
}

// Whether any node holds a fallback `value` in `row`. Such a value is decoded with the metadata of the row, so a row
// that has one must keep its metadata.
static bool _any_shredded_fallback(const std::vector<ShreddedFieldNode>& nodes, size_t row) {
    for (const auto& node : nodes) {
        if (_fallback_value_present(node.value_column.get(), row)) {
            return true;
        }
        if (node.kind != ShreddedFieldNode::Kind::ARRAY && _any_shredded_fallback(node.children, row)) {
            return true;
        }
    }
    return false;
}

// The object nodes that are present in `row` with nothing in them, i.e. the empty objects the typed columns cannot
// show. The outermost one is taken: whatever is below an empty object is empty too.
static void _collect_empty_object_nodes(const std::vector<ShreddedFieldNode>& nodes, size_t row,
                                        std::vector<const ShreddedFieldNode*>* out) {
    for (const auto& node : nodes) {
        if (node.kind == ShreddedFieldNode::Kind::ARRAY) {
            continue;
        }
        if (node.presence != nullptr && node.presence->is_present(row)) {
            bool has_content = false;
            Slice fallback;
            if (node.value_column != nullptr &&
                ColumnHelper::get_binary_slice_at(node.value_column.get(), row, &fallback) && fallback.size > 0) {
                has_content = true;
            }
            for (const auto& child : node.children) {
                has_content = has_content || _shredded_node_has_content(child, row);
            }
            if (!has_content) {
                out->push_back(&node);
                continue;
            }
        }
        _collect_empty_object_nodes(node.children, row, out);
    }
}

class VariantReadRangeBatchContext {
public:
    VariantReadRangeBatchContext(const std::vector<ShreddedFieldNode>& shredded_fields,
                                 const std::vector<TopBinding>& materialized_bindings,
                                 const Column* root_typed_value_column, const TypeDescriptor* root_typed_value_type,
                                 const BinaryColumn* metadata_column, const BinaryColumn* value_column,
                                 ImmutableNullData metadata_nulls, ImmutableNullData value_nulls,
                                 const ObjectPresenceSource* root_presence = nullptr,
                                 ShreddedRawEncoding root_raw_encoding = ShreddedRawEncoding::NONE,
                                 const ShreddedFieldNode* root_array_node = nullptr)
            : shredded_fields(&shredded_fields),
              root_raw_encoding(root_raw_encoding),
              root_array_node(root_array_node),
              materialized_bindings(materialized_bindings),
              root_typed_value_column(root_typed_value_column),
              root_typed_value_type(root_typed_value_type),
              metadata_column(metadata_column),
              value_column(value_column),
              metadata_nulls(metadata_nulls),
              value_nulls(value_nulls),
              has_typed_value_bitmap(metadata_column != nullptr ? metadata_column->size() : 0, false) {
        const size_t num_rows = has_typed_value_bitmap.size();
        if (!shredded_fields.empty()) {
            build_has_typed_value_bitmap(shredded_fields, num_rows, &has_typed_value_bitmap);
        }
        if (root_typed_value_column != nullptr) {
            for (size_t i = 0; i < num_rows; ++i) {
                if (has_typed_value_bitmap[i]) {
                    continue;
                }
                const Column* root_typed_data = nullptr;
                size_t root_typed_row = 0;
                if (ParquetUtils::get_non_null_data_column_and_row(root_typed_value_column, i, &root_typed_data,
                                                                   &root_typed_row)) {
                    has_typed_value_bitmap[i] = true;
                }
            }
        }
        if (root_array_node != nullptr && root_array_node->typed_value_column != nullptr) {
            for (size_t i = 0; i < num_rows; ++i) {
                const Column* list_data = nullptr;
                size_t list_row = 0;
                if (ParquetUtils::get_non_null_data_column_and_row(root_array_node->typed_value_column.get(), i,
                                                                   &list_data, &list_row)) {
                    has_typed_value_bitmap[i] = true;
                }
            }
        }
        if (root_presence != nullptr && !root_presence->present.empty()) {
            mark_rows_with_empty_objects(*root_presence);
        }
        // After the empty objects: a present `{}` row is flagged above and must not read as a variant null.
        mark_variant_null_rows();
    }

    // The shredded field owns its key: a row whose residual `value` holds the name of a shredded field of the top-level
    // object has to drop that key. A read-only probe flags the rows, so that a column without such a key is not rewritten;
    // the residual is rebuilt only for a flagged row, when the row is materialized. Call it once after the constructor.
    Status mark_rows_with_shadowed_keys() {
        if (shredded_fields->empty()) {
            return Status::OK();
        }
        _collect_shredded_names(*shredded_fields, &shredded_names);
        const size_t num_rows = has_typed_value_bitmap.size();
        for (size_t i = 0; i < num_rows; ++i) {
            if (metadata_nulls[i] || value_nulls[i]) {
                continue;
            }
            const Slice metadata = metadata_column->get_slice(i);
            const Slice value = value_column->get_slice(i);
            if (metadata.size == 0 || value.size == 0) {
                continue;
            }
            ASSIGN_OR_RETURN(const bool shadowed,
                             _has_object_field_named(std::string_view(metadata.data, metadata.size),
                                                     std::string_view(value.data, value.size), shredded_names));
            if (shadowed) {
                if (shadow_row.empty()) {
                    shadow_row.assign(num_rows, 0);
                }
                shadow_row[i] = 1;
                any_shadowed = true;
            }
        }
        return Status::OK();
    }

    // The variant group is present (its metadata is set) but holds neither a value nor a typed value: the variant is
    // a variant null, not a SQL NULL. A null metadata is what makes the whole variant SQL NULL.
    void mark_variant_null_rows() {
        const size_t num_rows = has_typed_value_bitmap.size();
        for (size_t i = 0; i < num_rows; ++i) {
            if (metadata_nulls[i] || has_typed_value_bitmap[i] || metadata_column->get_slice(i).size == 0) {
                continue;
            }
            if (!value_nulls[i] && value_column->get_slice(i).size != 0) {
                continue;
            }
            if (variant_null_row.empty()) {
                variant_null_row.assign(num_rows, 0);
            }
            variant_null_row[i] = 1;
            any_variant_null = true;
        }
    }

    // A present root object group with no value in it is `{}` (or holds empty objects below), and the typed columns
    // do not show it. Such a row needs a remain payload that carries the empty objects; flag it here.
    void mark_rows_with_empty_objects(const ObjectPresenceSource& root_presence) {
        const size_t num_rows = has_typed_value_bitmap.size();
        synthesize_row.assign(num_rows, 0);
        std::vector<const ShreddedFieldNode*> empties;
        for (size_t i = 0; i < num_rows; ++i) {
            if (!root_presence.is_present(i) || metadata_nulls[i]) {
                continue;
            }
            const bool base_absent = value_nulls[i] || value_column->get_slice(i).size == 0;
            empties.clear();
            _collect_empty_object_nodes(*shredded_fields, i, &empties);
            // Empty nested objects are added by rebuilding the remain payload with a new metadata dictionary. That
            // would break a fallback value of the row, which is decoded with the metadata of the row, so such a row
            // keeps what the typed columns show.
            const bool add_empties = !empties.empty() && !_any_shredded_fallback(*shredded_fields, i);
            if ((base_absent && !has_typed_value_bitmap[i]) || add_empties) {
                synthesize_row[i] = 1;
                any_synthesized = true;
                has_typed_value_bitmap[i] = true;
            }
        }
    }

    const std::vector<ShreddedFieldNode>* shredded_fields;

    // How the scalar root typed_value is written as a variant, when it is read raw.
    ShreddedRawEncoding root_raw_encoding;
    // The root typed_value when it is an array; its elements are resolved when the row is rebuilt.
    const ShreddedFieldNode* root_array_node;

    // Final output bindings after applying requested paths and per-batch materialization
    // decisions. These drive typed_paths/typed_columns layout in the result VariantColumn.
    const std::vector<TopBinding>& materialized_bindings;
    // Optional row-indexed top-level typed_value column for non-STRUCT root typed_value.
    const Column* root_typed_value_column;
    // Type descriptor paired with root_typed_value_column. Needed when encoding the root typed
    // datum back into canonical Variant metadata/value bytes.
    const TypeDescriptor* root_typed_value_type;
    // Base top-level variant payload columns from the file.
    const BinaryColumn* metadata_column;
    const BinaryColumn* value_column;
    // Null flags paired with the base payload columns above.
    ImmutableNullData metadata_nulls;
    ImmutableNullData value_nulls;
    // Per-row "any typed payload exists" summary over shredded fields plus root typed_value.
    // Used only for top-level row null/materialization decisions.
    std::vector<bool> has_typed_value_bitmap;
    // Rows that are a variant null; empty unless the batch has one.
    std::vector<uint8_t> variant_null_row;
    bool any_variant_null = false;
    // Rows whose remain payload must be rebuilt to carry empty objects; empty unless the file has object presence.
    std::vector<uint8_t> synthesize_row;
    bool any_synthesized = false;
    // Names of the top-level shredded fields, and the rows whose residual `value` holds one of them.
    ShreddedNameSet shredded_names;
    std::vector<uint8_t> shadow_row;
    bool any_shadowed = false;

    // Parallel to materialized_bindings: the batch ARRAY<VARIANT> column of each ARRAY binding, nullptr otherwise.
    std::vector<ColumnPtr> array_binding_columns;

    bool can_bulk_append_base_payload(bool has_outer_null_channel) const {
        if (root_typed_value_column != nullptr || any_variant_null || any_synthesized || any_shadowed ||
            root_array_node != nullptr) {
            return false;
        }
        if (has_outer_null_channel) {
            return true;
        }
        const size_t num_rows = has_typed_value_bitmap.size();
        for (size_t i = 0; i < num_rows; ++i) {
            const bool has_typed_value = has_typed_value_bitmap[i];
            if (metadata_nulls[i] || (value_nulls[i] && !has_typed_value)) {
                return false;
            }
            const Slice raw_metadata_slice = metadata_column->get_slice(i);
            const Slice raw_value_slice = value_column->get_slice(i);
            if ((raw_metadata_slice.size == 0 || raw_value_slice.size == 0) && !has_typed_value) {
                return false;
            }
        }
        return true;
    }
};

static void append_null_to_typed_bindings(VariantColumn* variant_column) {
    DCHECK(variant_column != nullptr);
    for (auto& typed_column : variant_column->mutable_typed_columns()) {
        typed_column->append_nulls(1);
    }
    for (auto& fallback_column : variant_column->mutable_fallback_columns()) {
        if (fallback_column != nullptr) {
            fallback_column->append_nulls(1);
        }
    }
}

class VariantReadRangeRowMaterializer {
public:
    VariantReadRangeRowMaterializer(const VariantReadRangeBatchContext& batch_ctx, size_t row,
                                    VariantColumn* variant_column)
            : _batch_ctx(batch_ctx), _row(row), _variant_column(variant_column) {}

    void set_row(size_t row) { _row = row; }

    StatusOr<bool> prepare() {
        const bool has_typed_value = _batch_ctx.has_typed_value_bitmap[_row];
        if (_batch_ctx.metadata_nulls[_row]) {
            return false;
        }
        if (_batch_ctx.any_variant_null && _batch_ctx.variant_null_row[_row]) {
            static constexpr char kVariantNull[] = {0x00};
            const Slice metadata = _batch_ctx.metadata_column->get_slice(_row);
            _raw_metadata = std::string_view(metadata.data, metadata.size);
            _raw_value = std::string_view();
            _row_metadata = _raw_metadata;
            _row_value = std::string_view(kVariantNull, sizeof(kVariantNull));
            return true;
        }
        // Iceberg shredded rows may carry payload only in typed_value with base `value` null.
        if (_batch_ctx.value_nulls[_row] && !has_typed_value) {
            return false;
        }

        const Slice raw_metadata_slice = _batch_ctx.metadata_column->get_slice(_row);
        const Slice raw_value_slice = _batch_ctx.value_column->get_slice(_row);
        if ((raw_metadata_slice.size == 0 || raw_value_slice.size == 0) && !has_typed_value) {
            return false;
        }

        _raw_metadata = std::string_view(raw_metadata_slice.data, raw_metadata_slice.size);
        _raw_value = std::string_view(raw_value_slice.data, raw_value_slice.size);
        _row_metadata = _raw_metadata;
        _row_value = _raw_value;

        RETURN_IF_ERROR(_drop_shadowed_residual_keys());
        ASSIGN_OR_RETURN(bool use_root_typed_row, _try_use_root_typed_row());
        if (use_root_typed_row) {
            return true;
        }

        RETURN_IF_ERROR(_try_synthesize_empty_objects());
        RETURN_IF_ERROR(_try_use_root_array_row());
        return true;
    }

    void append_top_level_row() const {
        DCHECK(_variant_column != nullptr);
        const Slice output_metadata(_row_metadata.data(), _row_metadata.size());
        const Slice output_value(_row_value.data(), _row_value.size());
        _variant_column->metadata_column()->append_datum(Datum(output_metadata));
        _variant_column->remain_value_column()->append_datum(Datum(output_value));
    }

    // append_bindings processes all materialized bindings for the current row.
    Status append_bindings() const {
        for (size_t i = 0; i < _batch_ctx.materialized_bindings.size(); ++i) {
            const auto& binding = _batch_ctx.materialized_bindings[i];
            Column* typed_col_dst = _variant_column->mutable_typed_columns()[i].get();
            if (binding.kind == TopBinding::Kind::SCALAR) {
                Column* fallback_dst = _variant_column->mutable_fallback_columns()[i].get();
                append_top_scalar_binding_value(_row, binding, typed_col_dst, fallback_dst);
            } else if (binding.kind == TopBinding::Kind::ARRAY) {
                DCHECK(_batch_ctx.array_binding_columns[i] != nullptr);
                Column* fallback_dst = _variant_column->mutable_fallback_columns()[i].get();
                append_top_array_binding_value(_row, binding, *_batch_ctx.array_binding_columns[i], typed_col_dst,
                                               fallback_dst);
            } else {
                // When the base value column is null (fully-shredded row), _row_value is an
                // empty string_view which is not a valid VariantValue.  Use the default null
                // VariantRowRef so that append_variant_binding_row treats any path lookup on
                // a missing full-row as null rather than crashing.
                VariantRowRef full_row =
                        _row_value.empty() ? VariantRowRef() : VariantRowRef(_row_metadata, _row_value);
                RETURN_IF_ERROR(VariantColumnReader::append_variant_binding_row(_row, binding, _raw_metadata, full_row,
                                                                                typed_col_dst));
            }
        }
        return Status::OK();
    }

private:
    // Rebuilds the remain payload of a row that holds empty objects: `{}` for the root, `{"p":{}}` for an empty `p`
    // and so on. The typed values of the row are overlaid on it later, so only the empty objects are added here.
    Status _try_synthesize_empty_objects() {
        if (!_batch_ctx.any_synthesized || !_batch_ctx.synthesize_row[_row]) {
            return Status::OK();
        }
        std::vector<const ShreddedFieldNode*> empties;
        _collect_empty_object_nodes(*_batch_ctx.shredded_fields, _row, &empties);
        std::optional<VariantRowRef> base;
        if (!_raw_value.empty()) {
            base.emplace(_raw_metadata, _raw_value);
        }
        std::vector<VariantBuilder::Overlay> overlays;
        for (const ShreddedFieldNode* node : empties) {
            ASSIGN_OR_RETURN(auto empty_object, _make_empty_object());
            overlays.emplace_back(
                    VariantBuilder::Overlay{.path = node->parsed_full_path, .value = std::move(empty_object)});
        }
        if (overlays.empty()) {
            ASSIGN_OR_RETURN(auto empty_object, _make_empty_object());
            overlays.emplace_back(VariantBuilder::Overlay{.path = VariantPath(), .value = std::move(empty_object)});
        }
        ASSIGN_OR_RETURN(auto built, VariantBuilder::build_row_from_overlays(base, std::move(overlays)));
        const auto metadata_raw = built.get_metadata().raw();
        const auto value_raw = built.get_value().raw();
        _root_typed_metadata_buf.assign(metadata_raw.data(), metadata_raw.size());
        _root_typed_value_buf.assign(value_raw.data(), value_raw.size());
        _row_metadata = std::string_view(_root_typed_metadata_buf.data(), _root_typed_metadata_buf.size());
        _row_value = std::string_view(_root_typed_value_buf.data(), _root_typed_value_buf.size());
        return Status::OK();
    }

    // A root typed_value array holds {value, typed_value} elements. Resolve each of them like an array field does and
    // use the result as the row, with a base array in `value` as the fallback.
    Status _try_use_root_array_row() {
        const ShreddedFieldNode* node = _batch_ctx.root_array_node;
        if (node == nullptr) {
            return Status::OK();
        }
        std::optional<std::string_view> base_value;
        if (!_raw_value.empty()) {
            base_value = _raw_value;
        }
        ASSIGN_OR_RETURN(auto rebuilt, _rebuild_array_overlay(_row, *node, _raw_metadata, base_value));
        if (!rebuilt.has_value()) {
            return Status::OK();
        }
        const auto metadata_raw = rebuilt->get_metadata().raw();
        const auto value_raw = rebuilt->get_value().raw();
        _root_typed_metadata_buf.assign(metadata_raw.data(), metadata_raw.size());
        _root_typed_value_buf.assign(value_raw.data(), value_raw.size());
        _row_metadata = std::string_view(_root_typed_metadata_buf.data(), _root_typed_metadata_buf.size());
        _row_value = std::string_view(_root_typed_value_buf.data(), _root_typed_value_buf.size());
        return Status::OK();
    }

    // Metadata with an empty dictionary (version 1) and an object with no fields.
    static StatusOr<VariantRowValue> _make_empty_object() {
        static constexpr char kMetadata[] = {0x01, 0x00, 0x00};
        static constexpr char kValue[] = {0x02, 0x00, 0x00};
        return VariantRowValue::create(std::string_view(kMetadata, sizeof(kMetadata)),
                                       std::string_view(kValue, sizeof(kValue)));
    }

    // Drops the residual fields that a shredded field owns. The metadata stays the one of the file.
    Status _drop_shadowed_residual_keys() {
        if (!_batch_ctx.any_shadowed || !_batch_ctx.shadow_row[_row]) {
            return Status::OK();
        }
        ASSIGN_OR_RETURN(const bool changed, _remove_object_fields(_raw_metadata, _raw_value, _batch_ctx.shredded_names,
                                                                   &_shadow_value_buf));
        if (changed) {
            _raw_value = std::string_view(_shadow_value_buf);
            _row_value = _raw_value;
        }
        return Status::OK();
    }

    StatusOr<bool> _try_use_root_typed_row() {
        if (_batch_ctx.root_typed_value_column == nullptr) {
            return false;
        }

        const Column* root_typed_data = nullptr;
        size_t root_typed_row = 0;
        if (!ParquetUtils::get_non_null_data_column_and_row(_batch_ctx.root_typed_value_column, _row, &root_typed_data,
                                                            &root_typed_row)) {
            return false;
        }

        DCHECK(_batch_ctx.root_typed_value_type != nullptr);
        ASSIGN_OR_RETURN(auto encoded,
                         _encode_typed_scalar(_batch_ctx.root_raw_encoding, *_batch_ctx.root_typed_value_type, "$",
                                              root_typed_data->get(root_typed_row)));

        auto metadata_raw = encoded.get_metadata().raw();
        auto value_raw = encoded.get_value().raw();
        _root_typed_metadata_buf.assign(metadata_raw.data(), metadata_raw.size());
        _root_typed_value_buf.assign(value_raw.data(), value_raw.size());
        _row_metadata = std::string_view(_root_typed_metadata_buf.data(), _root_typed_metadata_buf.size());
        _row_value = std::string_view(_root_typed_value_buf.data(), _root_typed_value_buf.size());
        return true;
    }

    const VariantReadRangeBatchContext& _batch_ctx;
    size_t _row;
    VariantColumn* _variant_column;

    std::string_view _raw_metadata;
    std::string_view _raw_value;
    std::string_view _row_metadata;
    std::string_view _row_value;
    std::string _root_typed_metadata_buf;
    std::string _root_typed_value_buf;
    std::string _shadow_value_buf;
};

Status VariantColumnReader::prepare() {
    if (_top_level.metadata_reader == nullptr) {
        return Status::InternalError("The metadata reader is required");
    }
    RETURN_IF_ERROR(_top_level.metadata_reader->prepare());
    if (_top_level.value_reader != nullptr) {
        RETURN_IF_ERROR(_top_level.value_reader->prepare());
    }
    if (_top_level.root_typed_value_reader != nullptr) {
        RETURN_IF_ERROR(_top_level.root_typed_value_reader->prepare());
    }
    RETURN_IF_ERROR(_prepare_object_presence(_top_level.root_presence.get()));
    if (_top_level.root_array_node != nullptr) {
        RETURN_IF_ERROR(_prepare_shredded_field_node(_top_level.root_array_node.get()));
    }
    for (auto& node : _shredded_fields) {
        RETURN_IF_ERROR(_prepare_shredded_field_node(&node));
    }
    // Determine whether base payload reads can be optimised.
    //
    // When every explicitly requested path resolves to a SCALAR typed_value node and there is
    // no root-level typed_value re-encoding, the metadata column is never needed (it is only
    // used for variant binary decoding).  We set _skip_base_payload = true in this case.
    //
    // Top-level value is only needed if leaf fallback values force us back to full
    // per-row reconstruction. For nullable variant columns, top-level metadata is only
    // decoded when statistics cannot prove the outer null mask is all zero.
    _skip_base_payload = false;
    if (!_requested_shredded_paths.empty() && _top_level.root_typed_value_reader == nullptr &&
        _top_level.root_array_node == nullptr) {
        _skip_base_payload = _requested_paths_are_scalar_typed_leaves(_shredded_fields, _requested_shredded_paths);
    }
    return Status::OK();
}

VariantVirtualZoneMapReader::VariantVirtualZoneMapReader(VariantColumnReader* source, VariantPath leaf_path)
        : VariantVirtualZoneMapReader(source, leaf_path, resolve_virtual_slot_type(source, leaf_path)) {}

VariantVirtualZoneMapReader::VariantVirtualZoneMapReader(VariantColumnReader* source, VariantPath leaf_path,
                                                         TypeDescriptor virtual_slot_type)
        : ColumnReader(nullptr),
          _source(source),
          _leaf_path(std::move(leaf_path)),
          _virtual_slot_type(std::move(virtual_slot_type)) {}

void VariantColumnReader::get_levels(level_t** def_levels, level_t** rep_levels, size_t* num_levels) {
    // value_reader carries the def/rep levels; metadata_reader levels would be dead-written. Without a value column
    // the metadata column is the only top-level one, and its levels are those of the variant group as well.
    if (_top_level.value_reader != nullptr) {
        _top_level.value_reader->get_levels(def_levels, rep_levels, num_levels);
    } else {
        _top_level.metadata_reader->get_levels(def_levels, rep_levels, num_levels);
    }
}

static void _set_need_parse_levels_for_shredded_field(ShreddedFieldNode* node, bool need_parse_levels) {
    if (node == nullptr) return;
    if (node->value_reader != nullptr) {
        node->value_reader->set_need_parse_levels(need_parse_levels);
    }
    if (node->typed_value_reader != nullptr) {
        node->typed_value_reader->set_need_parse_levels(need_parse_levels);
    }
    if (node->array_element_value_reader != nullptr) {
        node->array_element_value_reader->set_need_parse_levels(need_parse_levels);
    }
    for (auto& child : node->children) {
        _set_need_parse_levels_for_shredded_field(&child, need_parse_levels);
    }
}

void VariantColumnReader::set_need_parse_levels(bool need_parse_levels) {
    if (_top_level.metadata_reader != nullptr) {
        _top_level.metadata_reader->set_need_parse_levels(need_parse_levels);
    }
    if (_top_level.value_reader != nullptr) {
        _top_level.value_reader->set_need_parse_levels(need_parse_levels);
    }
    if (_top_level.root_typed_value_reader != nullptr) {
        _top_level.root_typed_value_reader->set_need_parse_levels(need_parse_levels);
    }
    _set_need_parse_levels_for_shredded_field(_top_level.root_array_node.get(), need_parse_levels);
    for (auto& node : _shredded_fields) {
        _set_need_parse_levels_for_shredded_field(&node, need_parse_levels);
    }
}

void VariantColumnReader::collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges,
                                                  int64_t* end_offset, ColumnIOTypeFlags types, bool active) {
    const TopLevelSkipFlags skip_flags = _compute_top_level_skip_flags();

    if (_top_level.metadata_reader != nullptr && !skip_flags.skip_metadata) {
        _top_level.metadata_reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    if (_null_only) {
        return;
    }
    if (_top_level.value_reader != nullptr && !skip_flags.skip_payload) {
        _top_level.value_reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    if (_top_level.root_typed_value_reader != nullptr) {
        _top_level.root_typed_value_reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    const std::vector<VariantPath>* requested_paths =
            _requested_shredded_paths.empty() ? nullptr : &_requested_shredded_paths;
    if (requested_paths == nullptr && _top_level.root_presence != nullptr &&
        _top_level.root_presence->reader != nullptr) {
        _top_level.root_presence->reader->collect_column_io_range(ranges, end_offset, types, active);
    }
    if (_top_level.root_array_node != nullptr) {
        _collect_shredded_field_io_range(*_top_level.root_array_node, ranges, end_offset, types, active, nullptr);
    }
    for (const auto& node : _shredded_fields) {
        _collect_shredded_field_io_range(node, ranges, end_offset, types, active, requested_paths);
    }
}

void VariantColumnReader::select_offset_index(const SparseRange<uint64_t>& range, const uint64_t rg_first_row) {
    const TopLevelSkipFlags skip_flags = _compute_top_level_skip_flags();

    if (_top_level.metadata_reader != nullptr && !skip_flags.skip_metadata) {
        _top_level.metadata_reader->select_offset_index(range, rg_first_row);
    }
    if (_null_only) {
        return;
    }
    if (_top_level.value_reader != nullptr && !skip_flags.skip_payload) {
        _top_level.value_reader->select_offset_index(range, rg_first_row);
    }
    if (_top_level.root_typed_value_reader != nullptr) {
        _top_level.root_typed_value_reader->select_offset_index(range, rg_first_row);
    }
    const std::vector<VariantPath>* requested_paths =
            _requested_shredded_paths.empty() ? nullptr : &_requested_shredded_paths;
    if (requested_paths == nullptr && _top_level.root_presence != nullptr &&
        _top_level.root_presence->reader != nullptr) {
        _top_level.root_presence->reader->select_offset_index(range, rg_first_row);
    }
    if (_top_level.root_array_node != nullptr) {
        _select_shredded_field_offset_index(*_top_level.root_array_node, range, rg_first_row, nullptr);
    }
    for (const auto& node : _shredded_fields) {
        _select_shredded_field_offset_index(node, range, rg_first_row, requested_paths);
    }
}

VariantColumnReader::TopLevelSkipFlags VariantColumnReader::_compute_top_level_skip_flags() const {
    TopLevelSkipFlags flags;
    if (_null_only) {
        // The outer null mask is the metadata column's null mask; it needs no other column, and when the
        // statistics prove it has no null, not even the metadata column.
        flags.skip_payload = true;
        flags.skip_metadata = _column_chunk_has_no_null(_top_level.metadata_reader.get());
        return flags;
    }
    flags.skip_payload = _top_level.root_typed_value_reader == nullptr && _top_level.root_array_node == nullptr &&
                         _requested_paths_are_scalar_typed_leaves(_shredded_fields, _requested_shredded_paths) &&
                         _requested_scalar_fallback_values_all_null(_shredded_fields, _requested_shredded_paths);
    flags.skip_metadata = flags.skip_payload && _column_chunk_has_no_null(_top_level.metadata_reader.get());
    return flags;
}

// Fast-path read when _skip_base_payload is true.
// Reads shredded fields, then calls select_materialized_bindings to detect per-field fallback
// rows (type mismatch → row value lives in node->value_column instead of typed_value_column).
// Returns true  → fast path handled everything; caller is done.
// Returns false → fallback rows detected; shredded fields are already populated and the caller
//                 must run the normal per-row path without re-reading shredded fields.
StatusOr<bool> VariantColumnReader::_read_range_skip_base_payload(const Range<uint64_t>& range, const Filter* filter,
                                                                  VariantColumn* variant_column,
                                                                  NullableColumn* nullable_column) {
    _top_level.root_typed_value_column = nullptr;
    const std::vector<VariantPath>* requested_paths = &_requested_shredded_paths;
    for (auto& node : _shredded_fields) {
        RETURN_IF_ERROR(_read_shredded_field_node(range, filter, &node, requested_paths));
    }

    // Derive num_rows from the first available typed_value_column.
    size_t num_rows = 0;
    for (const auto& node : _shredded_fields) {
        if (const Column* c = _find_first_typed_col(node); c != nullptr) {
            num_rows = c->size();
            break;
        }
    }

    std::vector<TopBinding> collected_bindings;
    collect_top_bindings(_shredded_fields, _requested_shredded_paths, false, &collected_bindings);

    // If any binding is VARIANT or has fallback values (which need the row metadata), signal the caller to use
    // the normal per-row path. Shredded fields are already populated so the caller skips re-reading them.
    std::vector<TopBinding> materialized_bindings = select_materialized_bindings(collected_bindings, num_rows);
    for (const auto& b : materialized_bindings) {
        if (b.kind == TopBinding::Kind::VARIANT || b.with_fallback) {
            return false;
        }
    }

    // No fallback rows: bulk-copy typed_value columns directly.
    std::vector<std::string> typed_paths;
    std::vector<TypeDescriptor> typed_types;
    MutableColumns typed_columns;
    typed_paths.reserve(collected_bindings.size());
    typed_types.reserve(collected_bindings.size());
    typed_columns.reserve(collected_bindings.size());
    for (const auto& binding : collected_bindings) {
        typed_paths.emplace_back(binding.path);
        typed_types.emplace_back(binding.type);
        typed_columns.emplace_back(ColumnHelper::create_column(binding.type, true));
    }
    variant_column->set_shredded_columns(std::move(typed_paths), std::move(typed_types), std::move(typed_columns),
                                         nullptr, nullptr);

    for (size_t bi = 0; bi < collected_bindings.size(); ++bi) {
        const TopBinding& binding = collected_bindings[bi];
        const Column* src = binding.node != nullptr ? binding.node->typed_value_column.get() : nullptr;
        Column* col_dst = variant_column->mutable_typed_columns()[bi].get();
        if (src == nullptr) {
            col_dst->append_nulls(num_rows);
            continue;
        }
        DCHECK_EQ(src->size(), num_rows) << "typed_value_column size mismatch for '" << binding.path << "': expected "
                                         << num_rows << ", got " << src->size();
        if (src->size() != num_rows) {
            col_dst->append_nulls(num_rows);
            continue;
        }
        col_dst->append(*src, 0, num_rows);
    }
    DCHECK_EQ(variant_column->size(), num_rows);

    // Outer row-null mask from metadata column: metadata null ↔ variant row is null (shredding spec).
    // The value column is null for both "variant is null" and "all fields fully shredded", so it
    // cannot be used as a reliable null indicator here.
    if (nullable_column != nullptr) {
        DCHECK(_top_level.metadata_reader != nullptr);
        auto* outer_null = nullable_column->null_column_raw_ptr();
        if (_column_chunk_has_no_null(_top_level.metadata_reader.get())) {
            outer_null->get_data().assign(num_rows, 0);
            nullable_column->set_has_null(false);
        } else {
            ColumnPtr metadata_col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
            RETURN_IF_ERROR(_top_level.metadata_reader->read_range(range, filter, metadata_col));
            const auto* metadata_nullable = down_cast<const NullableColumn*>(metadata_col.get());
            DCHECK_EQ(metadata_nullable->size(), num_rows);
            outer_null->get_data().assign(metadata_nullable->null_column()->get_data().begin(),
                                          metadata_nullable->null_column()->get_data().end());
            nullable_column->set_has_null(metadata_nullable->has_null());
        }
    }
    return true;
}

// Null-mask-only read (`v IS [NOT] NULL`). Metadata null <-> variant row is SQL NULL (shredding spec), so the
// outer null mask comes from the metadata column alone. The data rows are placeholders: the FE only sends this
// path when nothing reads the column's values.
Status VariantColumnReader::_read_range_null_only(const Range<uint64_t>& range, const Filter* filter,
                                                  VariantColumn* variant_column, NullableColumn* nullable_column) {
    const size_t num_rows = range.span_size();
    if (nullable_column == nullptr) {
        if (!variant_column->append_nulls(num_rows)) {
            return Status::InternalError("failed to append placeholder rows to the variant column");
        }
        return Status::OK();
    }

    auto& outer_nulls = nullable_column->null_column_raw_ptr()->get_data();
    if (_column_chunk_has_no_null(_top_level.metadata_reader.get())) {
        outer_nulls.resize(outer_nulls.size() + num_rows, 0);
    } else {
        ColumnPtr metadata_col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        RETURN_IF_ERROR(_top_level.metadata_reader->read_range(range, filter, metadata_col));
        const auto* metadata_nullable = down_cast<const NullableColumn*>(metadata_col.get());
        if (metadata_nullable->size() != num_rows) {
            return Status::InternalError(
                    strings::Substitute("variant metadata rows mismatch in null-only read, expected=$0, actual=$1",
                                        num_rows, metadata_nullable->size()));
        }
        const auto& metadata_nulls = metadata_nullable->null_column()->get_data();
        outer_nulls.insert(outer_nulls.end(), metadata_nulls.begin(), metadata_nulls.end());
    }
    if (!variant_column->append_nulls(num_rows)) {
        return Status::InternalError("failed to append placeholder rows to the variant column");
    }
    nullable_column->update_has_null();
    return Status::OK();
}

Status VariantColumnReader::read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) {
    auto* dst_mut = dst->as_mutable_raw_ptr();
    VariantColumn* variant_column = nullptr;
    NullableColumn* nullable_column = nullptr;
    if (dst->is_nullable()) {
        nullable_column = down_cast<NullableColumn*>(dst_mut);
        DCHECK(nullable_column->data_column_raw_ptr()->is_variant());
        variant_column = down_cast<VariantColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        DCHECK(dst->is_variant());
        DCHECK(!get_column_parquet_field()->is_nullable);
        variant_column = down_cast<VariantColumn*>(dst_mut);
    }

    if (_null_only) {
        return _read_range_null_only(range, filter, variant_column, nullable_column);
    }

    // Fast path: all requested paths are SCALAR typed_value leaves and base payload is not needed.
    // If the fast path detects per-field fallback rows it returns false; shredded fields are
    // already populated so we fall through to the normal path skipping shredded re-reads.
    bool shredded_already_read = false;
    const size_t rows_before = dst->size();
    if (_skip_base_payload) {
        ASSIGN_OR_RETURN(bool handled, _read_range_skip_base_payload(range, filter, variant_column, nullable_column));
        if (handled) {
            if (_stats != nullptr) {
                _stats->parquet_variant_typed_only_rows += dst->size() - rows_before;
            }
            return Status::OK();
        }
        shredded_already_read = true;
    }

    ColumnPtr metadata_col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    ColumnPtr value_col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    RETURN_IF_ERROR(_top_level.metadata_reader->read_range(range, filter, metadata_col));
    if (_top_level.value_reader != nullptr) {
        RETURN_IF_ERROR(_top_level.value_reader->read_range(range, filter, value_col));
    } else {
        // No value column: every row has an absent base payload.
        value_col->as_mutable_raw_ptr()->append_nulls(metadata_col->size());
    }
    // root_typed_value_reader is always nullptr when _skip_base_payload is true, so this branch
    // is only reached from the non-skip path.
    if (_top_level.root_typed_value_reader != nullptr) {
        DCHECK(!_skip_base_payload);
        DCHECK(_top_level.root_typed_value_type != nullptr);
        if (!_top_level.root_unsupported_reason.empty()) {
            return Status::NotSupported(_top_level.root_unsupported_reason);
        }
        _top_level.root_typed_value_column = ColumnHelper::create_column(*_top_level.root_typed_value_type, true);
        RETURN_IF_ERROR(
                _top_level.root_typed_value_reader->read_range(range, filter, _top_level.root_typed_value_column));
    } else {
        _top_level.root_typed_value_column = nullptr;
    }

    if (_requested_shredded_paths.empty()) {
        RETURN_IF_ERROR(_read_object_presence(range, filter, _top_level.root_presence.get()));
    } else if (_top_level.root_presence != nullptr) {
        _top_level.root_presence->present.clear();
    }
    if (_top_level.root_array_node != nullptr) {
        RETURN_IF_ERROR(_read_shredded_field_node(range, filter, _top_level.root_array_node.get(), nullptr));
    }

    if (!shredded_already_read) {
        const std::vector<VariantPath>* requested_paths =
                _requested_shredded_paths.empty() ? nullptr : &_requested_shredded_paths;
        for (auto& node : _shredded_fields) {
            RETURN_IF_ERROR(_read_shredded_field_node(range, filter, &node, requested_paths));
        }
    }

    auto* metadata_nullable = down_cast<NullableColumn*>(metadata_col->as_mutable_raw_ptr());
    auto* value_nullable = down_cast<NullableColumn*>(value_col->as_mutable_raw_ptr());
    const auto* metadata_column = down_cast<const BinaryColumn*>(metadata_nullable->data_column().get());
    const auto* value_column = down_cast<const BinaryColumn*>(value_nullable->data_column().get());
    const auto& metadata_nulls = metadata_nullable->null_column()->get_data();
    const auto& value_nulls = value_nullable->null_column()->get_data();
    RETURN_IF_ERROR(_check_root_value_conflicts(value_column, value_nulls, _top_level.root_typed_value_column.get(),
                                                _shredded_fields, _top_level.root_presence.get()));
    // Verify metadata and value columns are aligned
    DCHECK_EQ(metadata_column->size(), value_column->size());
    DCHECK_EQ(metadata_nulls.size(), value_nulls.size());
    DCHECK_EQ(metadata_nulls.size(), metadata_column->size());

    const size_t num_rows = metadata_column->size();

    // When no explicit paths are requested, auto-discover paths from the shredded field tree.
    // Discovery depends on whether this batch carries residual values of partially shredded objects,
    // so it runs per batch.
    std::vector<VariantPath> auto_paths;
    if (_requested_shredded_paths.empty()) {
        collect_all_top_binding_paths(_shredded_fields, num_rows, &auto_paths);
    }
    const std::vector<VariantPath>& effective_paths =
            _requested_shredded_paths.empty() ? auto_paths : _requested_shredded_paths;

    std::vector<TopBinding> collected_bindings;
    collect_top_bindings(_shredded_fields, effective_paths, _requested_shredded_paths.empty(), &collected_bindings);
    std::vector<TopBinding> materialized_bindings = select_materialized_bindings(collected_bindings, num_rows);
    std::vector<std::string> typed_paths;
    std::vector<TypeDescriptor> typed_types;
    MutableColumns typed_columns;
    MutableColumns fallback_columns;
    typed_paths.reserve(materialized_bindings.size());
    typed_types.reserve(materialized_bindings.size());
    typed_columns.reserve(materialized_bindings.size());
    fallback_columns.reserve(materialized_bindings.size());
    for (const auto& binding : materialized_bindings) {
        typed_paths.emplace_back(binding.path);
        typed_types.emplace_back(binding.type);
        // One-level only: SCALAR → scalar column, VARIANT → plain VariantColumn (no nested typed_columns).
        typed_columns.emplace_back(ColumnHelper::create_column(binding.type, true));
        fallback_columns.emplace_back(binding.with_fallback ? VariantColumn::create_fallback_column() : nullptr);
    }
    const bool has_array_binding =
            std::any_of(materialized_bindings.begin(), materialized_bindings.end(),
                        [](const TopBinding& binding) { return binding.kind == TopBinding::Kind::ARRAY; });
    NullColumn reconstructed_null_column(num_rows);
    auto& reconstructed_nulls = reconstructed_null_column.get_data();
    bool has_reconstructed_null = false;

    // batch_ctx is built first so has_typed_value_bitmap is available for both code paths.
    VariantReadRangeBatchContext batch_ctx(
            _shredded_fields, materialized_bindings, _top_level.root_typed_value_column.get(),
            _top_level.root_typed_value_type.get(), metadata_column, value_column, metadata_nulls, value_nulls,
            _top_level.root_presence.get(), _top_level.root_raw_encoding, _top_level.root_array_node.get());
    batch_ctx.array_binding_columns.resize(materialized_bindings.size());
    // A residual that is corrupt where a shadowed key is looked up fails the read, as the rebuild of the row would.
    RETURN_IF_ERROR(batch_ctx.mark_rows_with_shadowed_keys());
    if (has_array_binding) {
        // Array elements are decoded with the metadata of the row they belong to.
        std::vector<Slice> row_metadata(num_rows);
        for (size_t i = 0; i < num_rows; ++i) {
            if (!metadata_nulls[i]) {
                row_metadata[i] = metadata_column->get_slice(i);
            }
        }
        for (size_t i = 0; i < materialized_bindings.size(); ++i) {
            const TopBinding& binding = materialized_bindings[i];
            if (binding.kind != TopBinding::Kind::ARRAY) {
                continue;
            }
            auto array_column = build_array_variant_column(*binding.node, row_metadata, 0);
            if (!array_column.ok()) {
                return array_column.status().clone_and_prepend(
                        strings::Substitute("build shredded variant array failed, path=$0", binding.path));
            }
            batch_ctx.array_binding_columns[i] = std::move(array_column).value();
        }
    }

    variant_column->set_shredded_columns(std::move(typed_paths), std::move(typed_types), std::move(typed_columns),
                                         std::move(fallback_columns), BinaryColumn::create(), BinaryColumn::create());

    // Per-row materialization path keeps the top-level metadata/value as the base remain
    // payload. Shredded bindings are stored separately in typed_columns so full-row
    // reconstruction is deferred until a caller asks VariantColumn to materialize a row.
    const bool bulk_append_base_payload = batch_ctx.can_bulk_append_base_payload(dst->is_nullable());
    if (bulk_append_base_payload) {
        variant_column->metadata_column()->append(*metadata_column, 0, num_rows);
        variant_column->remain_value_column()->append(*value_column, 0, num_rows);
    }

    VariantReadRangeRowMaterializer materializer(batch_ctx, 0, variant_column);
    for (size_t i = 0; i < num_rows; ++i) {
        materializer.set_row(i);
        ASSIGN_OR_RETURN(bool prepared, materializer.prepare());
        if (!prepared) {
            if (bulk_append_base_payload) {
                append_null_to_typed_bindings(variant_column);
            } else {
                variant_column->append_shredded_null();
            }
            reconstructed_nulls[i] = 1;
            has_reconstructed_null = true;
            continue;
        }
        if (!bulk_append_base_payload) {
            materializer.append_top_level_row();
        }
        RETURN_IF_ERROR(materializer.append_bindings());
        reconstructed_nulls[i] = 0;
    }
    DCHECK_EQ(variant_column->size(), num_rows)
            << "Variant column size mismatch: expected " << num_rows << ", got " << variant_column->size();

    // Handle nullable column null flags
    if (dst->is_nullable()) {
        DCHECK(nullable_column != nullptr);
        DCHECK_EQ(variant_column->size(), num_rows)
                << "Variant column size must equal num_rows before setting nullable flags";
        nullable_column->null_column_raw_ptr()->swap_column(reconstructed_null_column);
        nullable_column->set_has_null(has_reconstructed_null);
        DCHECK_EQ(nullable_column->size(), num_rows) << "Final nullable column size mismatch";
    } else {
        // Non-nullable variant column
        DCHECK_EQ(variant_column->size(), num_rows) << "Final variant column size must equal num_rows";
    }

    if (_stats != nullptr) {
        // The batch is counted once: as fallback rows when the typed-only fast path ran first and found fallback
        // values, otherwise as rows read together with the base payload.
        (shredded_already_read ? _stats->parquet_variant_fast_path_fallback_rows
                               : _stats->parquet_variant_base_payload_rows) += dst->size() - rows_before;
    }
    return Status::OK();
}

const ColumnReader* VariantColumnReader::filterable_typed_value_reader_for_path(const VariantPath& path) const {
    const ShreddedFieldNode* found_node = find_shredded_field_node_for_path(_shredded_fields, path);
    if (found_node == nullptr) return nullptr;
    if (found_node->kind != ShreddedFieldNode::Kind::SCALAR) return nullptr;
    // A raw typed_value is not a column of the type the query would compare it with.
    if (found_node->raw_encoding != ShreddedRawEncoding::NONE) return nullptr;
    if (found_node->typed_value_reader == nullptr) return nullptr;
    if (found_node->typed_value_read_type == nullptr) return nullptr;
    {
        LogicalType lt = found_node->typed_value_read_type->type;
        if (lt == TYPE_BINARY || lt == TYPE_VARBINARY) return nullptr;
    }
    return found_node->typed_value_reader.get();
}

ColumnReader* VariantColumnReader::scalar_typed_value_reader_for_path(const VariantPath& path) {
    const ShreddedFieldNode* found_node = find_shredded_field_node_for_path(_shredded_fields, path);
    if (found_node == nullptr) return nullptr;
    if (found_node->kind != ShreddedFieldNode::Kind::SCALAR) return nullptr;
    if (found_node->raw_encoding != ShreddedRawEncoding::NONE) return nullptr;
    if (found_node->typed_value_reader == nullptr) return nullptr;
    return found_node->typed_value_reader.get();
}

const TypeDescriptor* VariantColumnReader::typed_value_read_type_for_path(const VariantPath& path) const {
    const ShreddedFieldNode* found_node = find_shredded_field_node_for_path(_shredded_fields, path);
    if (found_node == nullptr || found_node->kind != ShreddedFieldNode::Kind::SCALAR ||
        found_node->raw_encoding != ShreddedRawEncoding::NONE) {
        return nullptr;
    }
    return found_node->typed_value_read_type.get();
}

bool VariantColumnReader::fallback_values_all_null_in_row_group_for_path(const VariantPath& path,
                                                                         uint64_t rg_num_rows) const {
    const ShreddedFieldNode* found_node = find_shredded_field_node_for_path(_shredded_fields, path);
    if (found_node == nullptr || found_node->kind != ShreddedFieldNode::Kind::SCALAR) return false;
    if (found_node->value_reader == nullptr) return true;

    return _column_chunk_all_null_for_num_rows(found_node->value_reader.get(), rg_num_rows);
}

bool VariantVirtualZoneMapReader::_prepare_delegate_predicates(
        const std::vector<const ColumnPredicate*>& predicates, ObjectPool* pool, const uint64_t rg_num_rows,
        const ColumnReader** leaf_reader, std::vector<const ColumnPredicate*>* rewritten_predicates,
        bool for_bloom_filter) const {
    DCHECK(pool != nullptr);
    DCHECK(leaf_reader != nullptr);
    DCHECK(rewritten_predicates != nullptr);
    *leaf_reader = nullptr;

    if (_source == nullptr) {
        VLOG_FILE << "skip variant virtual typed_value pushdown for path=" << _leaf_path.to_shredded_path().value_or("")
                  << " because source reader is unavailable";
        return false;
    }
    *leaf_reader = _source->filterable_typed_value_reader_for_path(_leaf_path);
    const TypeDescriptor* leaf_type = _source->typed_value_read_type_for_path(_leaf_path);
    if (*leaf_reader == nullptr || leaf_type == nullptr) {
        VLOG_FILE << "skip variant virtual typed_value pushdown for path=" << _leaf_path.to_shredded_path().value_or("")
                  << " because leaf reader/type is unavailable";
        return false;
    }
    // ColumnPredicate::convert_to() converts only the literal; it does not derive the inverse
    // predicate of CAST(leaf AS virtual_type). For a lossy cross-type projection, delegating
    // the converted predicate to leaf statistics can incorrectly prune matching rows.
    // The exceptions are a lossless integer widening whose literals all fit the narrower leaf type, and a DECIMAL leaf
    // under a DECIMAL type of another precision or scale (rewrite_decimal_over_decimal_predicates).
    const bool decimal_over_decimal = is_decimal_over_decimal(*leaf_type, _virtual_slot_type);
    if (*leaf_type != _virtual_slot_type && !decimal_over_decimal &&
        !can_delegate_across_integer_widening(predicates, *leaf_type, _virtual_slot_type)) {
        VLOG_FILE << "skip cross-type variant virtual predicate pushdown for path="
                  << _leaf_path.to_shredded_path().value_or("") << ", leaf type=" << leaf_type->debug_string()
                  << ", virtual slot type=" << _virtual_slot_type.debug_string();
        return false;
    }
    // Variant shredding only permits data skipping on typed_value statistics when the paired
    // fallback `value` column is null for the entire row group. Otherwise min/max/bloom on
    // typed_value cover only the typed subset, while the engine may still match fallback rows
    // via implicit variant casts (for example Variant -> STRING), so skipping would be unsafe.
    if (!_source->fallback_values_all_null_in_row_group_for_path(_leaf_path, rg_num_rows)) {
        VLOG_FILE << "skip variant virtual typed_value pushdown for path=" << _leaf_path.to_shredded_path().value_or("")
                  << " because fallback value column may contain non-null rows in this row group";
        return false;
    }

    // A DECIMAL predicate of another scale is restated as a range, which the Parquet bloom filter cannot use; only an
    // IS [NOT] NULL is kept for the batch, as the caller's AND / OR and its overflow handling expect. Skip the rewrite,
    // which walks the constants of an IN list and allocates the predicates, when there is none.
    if (for_bloom_filter && decimal_over_decimal &&
        std::none_of(predicates.begin(), predicates.end(), [](const ColumnPredicate* predicate) {
            return predicate != nullptr &&
                   (predicate->type() == PredicateType::kIsNull || predicate->type() == PredicateType::kNotNull);
        })) {
        VLOG_FILE << "skip the bloom filter of the variant virtual path=" << _leaf_path.to_shredded_path().value_or("")
                  << ": a decimal predicate of another scale is restated as a range";
        return false;
    }

    // TODO(variant): remove virtual-slot/leaf duality by materializing rewritten predicates
    // once during planning instead of per filter invocation.
    Status st = decimal_over_decimal ? rewrite_decimal_over_decimal_predicates(
                                               predicates, *leaf_type, _virtual_slot_type, pool, rewritten_predicates)
                                     : rewrite_delegate_predicates(predicates, *leaf_type, pool, rewritten_predicates);
    if (!st.ok()) {
        VLOG_FILE << "skip variant virtual typed_value pushdown for path=" << _leaf_path.to_shredded_path().value_or("")
                  << ", slot type " << _virtual_slot_type.debug_string() << " cannot delegate to leaf type "
                  << leaf_type->debug_string() << ": " << st.to_string();
        return false;
    }
    return true;
}

StatusOr<bool> VariantVirtualZoneMapReader::row_group_zone_map_filter(
        const std::vector<const ColumnPredicate*>& predicates, CompoundNodeType pred_relation,
        const uint64_t rg_first_row, const uint64_t rg_num_rows) const {
    ObjectPool pool;
    const ColumnReader* leaf = nullptr;
    std::vector<const ColumnPredicate*> rewritten_predicates;
    if (!_prepare_delegate_predicates(predicates, &pool, rg_num_rows, &leaf, &rewritten_predicates)) {
        return false;
    }
    return leaf->row_group_zone_map_filter(rewritten_predicates, pred_relation, rg_first_row, rg_num_rows);
}

StatusOr<bool> VariantVirtualZoneMapReader::page_index_zone_map_filter(
        const std::vector<const ColumnPredicate*>& predicates, SparseRange<uint64_t>* row_ranges,
        CompoundNodeType pred_relation, const uint64_t rg_first_row, const uint64_t rg_num_rows) {
    ObjectPool pool;
    const ColumnReader* leaf = nullptr;
    std::vector<const ColumnPredicate*> rewritten_predicates;
    if (!_prepare_delegate_predicates(predicates, &pool, rg_num_rows, &leaf, &rewritten_predicates)) {
        return false;
    }

    // page_index_zone_map_filter is non-const in the base class; cast is safe because the
    // underlying object is non-const (it's a reader owned by VariantColumnReader).
    return const_cast<ColumnReader*>(leaf)->page_index_zone_map_filter(rewritten_predicates, row_ranges, pred_relation,
                                                                       rg_first_row, rg_num_rows);
}

StatusOr<bool> VariantVirtualZoneMapReader::row_group_bloom_filter(
        const std::vector<const ColumnPredicate*>& predicates, CompoundNodeType pred_relation,
        const uint64_t rg_first_row, const uint64_t rg_num_rows) const {
    ObjectPool pool;
    const ColumnReader* leaf = nullptr;
    std::vector<const ColumnPredicate*> rewritten_predicates;
    if (!_prepare_delegate_predicates(predicates, &pool, rg_num_rows, &leaf, &rewritten_predicates,
                                      /*for_bloom_filter=*/true)) {
        return false;
    }
    return leaf->row_group_bloom_filter(rewritten_predicates, pred_relation, rg_first_row, rg_num_rows);
}

} // namespace starrocks::parquet
