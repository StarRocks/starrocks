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

#include "common/object_pool.h"
#include "exprs/expr.h"
#include "runtime/runtime_fwd.h"

namespace starrocks {

// `col MATCH|MATCH_ANY|MATCH_ALL|MATCH_PHRASE 'query'`. The core expression can only be answered by the
// column's GIN index during the scan; evaluating it fails. When the FE attaches the index properties
// (match_gin_properties), the expression factory builds an extension subclass that evaluates it row by row
// instead.
class MatchExpr : public Expr {
public:
    MatchExpr(const TExprNode& node) : Expr(node) {}
    ~MatchExpr() override = default;

    Expr* clone(ObjectPool* pool) const override { return pool->add(new MatchExpr(*this)); }
    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;
    Status prepare(RuntimeState* state, ExprContext* context) override;
};

} // namespace starrocks
