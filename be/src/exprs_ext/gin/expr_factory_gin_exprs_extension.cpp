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

#include "common/object_pool.h"
#include "exprs/expr_factory.h"
#include "exprs_ext/gin/gin_match_expr.h"

namespace starrocks {

namespace {

Expr* create_gin_match_expr(ObjectPool* pool, const TExprNode& texpr_node) {
    return pool->add(new GinMatchExpr(texpr_node));
}

struct ExprFactoryGinExprsExtensionRegistrar {
    ExprFactoryGinExprsExtensionRegistrar() { ExprFactory::set_match_expr_creator(create_gin_match_expr); }
};

ExprFactoryGinExprsExtensionRegistrar k_expr_factory_gin_exprs_extension_registrar;

} // namespace

} // namespace starrocks
