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

#include "exprs_ext/gin/gin_match_expr.h"

#include <fmt/format.h>

#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "storage/index/inverted/gin_row_matcher.h"

namespace starrocks {

GinMatchExpr::GinMatchExpr(const TExprNode& node) : MatchExpr(node) {
    if (node.__isset.match_gin_properties) {
        _gin_properties = node.match_gin_properties;
    }
}

StatusOr<ColumnPtr> GinMatchExpr::evaluate_checked(ExprContext* context, Chunk* ptr) {
    if (get_num_children() != 2) {
        return Status::InternalError("MATCH expects two operands");
    }
    ASSIGN_OR_RETURN(ColumnPtr text, get_child(0)->evaluate_checked(context, ptr));
    ASSIGN_OR_RETURN(ColumnPtr query, get_child(1)->evaluate_checked(context, ptr));
    const size_t num_rows = text->size();

    ColumnViewer<TYPE_VARCHAR> query_viewer(query);
    if (query->size() == 0 || query_viewer.is_null(0)) {
        return ColumnHelper::create_const_null_column(num_rows);
    }
    if (!query->is_constant()) {
        return Status::InvalidArgument("the right operand of MATCH must be a constant string");
    }

    auto matcher_or = GinRowMatcher::create(_gin_properties, op(), query_viewer.value(0));
    if (!matcher_or.ok()) {
        return Status::NotSupported(
                fmt::format("MATCH cannot be evaluated outside the GIN index: {}", matcher_or.status().message()));
    }
    auto& matcher = matcher_or.value();

    ColumnViewer<TYPE_VARCHAR> text_viewer(text);
    ColumnBuilder<TYPE_BOOLEAN> builder(num_rows);
    for (size_t row = 0; row < num_rows; ++row) {
        if (text_viewer.is_null(row)) {
            builder.append_null();
            continue;
        }
        ASSIGN_OR_RETURN(bool matched, matcher->matches(text_viewer.value(row)));
        builder.append(matched);
    }
    return builder.build(text->is_constant());
}

} // namespace starrocks
