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

#include <map>
#include <string>

#include "exprs/match_expr.h"

namespace starrocks {

// A MATCH whose column has a GIN index the FE described (TExprNode.match_gin_properties). The scan still answers
// it from the index where it can; anywhere else (above a join, in a projection, in a CASE, with the GIN filter
// disabled, ...) it is evaluated row by row with the index's own tokenizer and query semantics, so it returns
// the rows the index would have returned instead of failing.
class GinMatchExpr final : public MatchExpr {
public:
    explicit GinMatchExpr(const TExprNode& node);

    Expr* clone(ObjectPool* pool) const override { return pool->add(new GinMatchExpr(*this)); }

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

private:
    std::map<std::string, std::string> _gin_properties;
};

} // namespace starrocks
