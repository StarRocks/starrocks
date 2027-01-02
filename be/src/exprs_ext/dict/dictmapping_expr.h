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

#include <memory>
#include <mutex>

#include "common/global_types.h"
#include "common/object_pool.h"
#include "exprs/column_ref.h"
#include "exprs/dictmapping_expr_interface.h"
#include "exprs/expr.h"
#include "glog/logging.h"
#include "gutil/casts.h"

namespace starrocks {
class RuntimeState;
// DictMappingExpr.
// The original expression will be rewritten as a dictionary mapping function in the global field optimization.
// child(0) was input lowcardinality dictionary column (input was ID type).
// child(1) was origin expr (input was string type).
//
// in Global Dictionary Optimization. The process of constructing a dictionary mapping requires
// a new dictionary to be constructed using the origin global dictionary columns as input columns.
// So BE needs to know the original expressions.
class DictMappingExpr final : public Expr, public DictMappingExprInterface {
public:
    DictMappingExpr(const TExprNode& node);

    Expr* clone(ObjectPool* pool) const override { return pool->add(new DictMappingExpr(*this)); }

    Status open(RuntimeState* state, ExprContext* context, FunctionContext::FunctionStateScope scope) override;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    bool is_dictmapping_expr() const override { return true; }

    bool support_ngram_bloom_filter(ExprContext* context) const override {
        return get_child(1)->support_ngram_bloom_filter(context);
    }

    bool ngram_bloom_filter(ExprContext* context, const BloomFilter* bf,
                            const NgramBloomFilterReaderOptions& reader_options) const override {
        return get_child(1)->ngram_bloom_filter(context, bf, reader_options);
    }

    template <class Rewrite>
    Status rewrite(Rewrite&& rewriter) {
        std::call_once(*_rewrite_once_flag, [&]() {
            DCHECK(dict_func_expr == nullptr);
            auto rewrite_result = rewriter();
            _rewrite_status = rewrite_result.status();
            if (_rewrite_status.ok()) {
                dict_func_expr = rewrite_result.value();
                DCHECK(dict_func_expr != nullptr);
            }
        });
        return _rewrite_status;
    }

    SlotId slot_id() const {
        DCHECK_GE(children().size(), 2);
        return down_cast<const ColumnRef*>(get_child(0))->slot_id();
    }

    int get_slot_ids(std::vector<SlotId>* slot_ids) const override { return get_child(1)->get_slot_ids(slot_ids); }

    void set_output_id(SlotId id) { _output_id = id; }

    SlotId get_output_id() const { return _output_id; }

    void disable_open_rewrite() { _open_rewrite = false; }

    SlotId dict_mapping_slot_id() const override { return slot_id(); }

    Expr* dict_mapping_origin_expr() const override {
        DCHECK_GE(children().size(), 2);
        return get_child(1);
    }

    Status rewrite_dict_mapping_expr(const std::function<StatusOr<Expr*>()>& rewriter) override {
        return rewrite(rewriter);
    }

    void set_dict_mapping_output_id(SlotId id) override { set_output_id(id); }

    void disable_dict_mapping_open_rewrite() override { disable_open_rewrite(); }

private:
    std::shared_ptr<std::once_flag> _rewrite_once_flag = std::make_shared<std::once_flag>();
    Status _rewrite_status;
    // used for dictionary expression calculation.
    // the input columns are dictionary columns
    Expr* dict_func_expr = nullptr;

    SlotId _output_id = -1;

    bool _open_rewrite = true;
};
} // namespace starrocks
