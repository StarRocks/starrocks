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

#include <benchmark/benchmark.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "common/logging.h"
#include "common/object_pool.h"
#include "storage_primitive/column_predicate.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"
#include "types/type_info.h"

namespace starrocks {

namespace {

constexpr uint16_t kChunkSize = 4096;
constexpr uint64_t kBaseSeed = 0x5A17BEEF12345678ULL;
constexpr ColumnId kWorkspaceCid = 0;
constexpr ColumnId kPageCid = 1;

// Pre-PR baseline mirroring BinaryColumnPredicateCmpBase<TYPE_VARCHAR, EqEval/NeEval>:
// can_vectorized() == false, scalar Slice::operator== / != in evaluate_branchless and t_evaluate.
template <bool IsNe>
class LegacyBinaryCmpPredicate final : public ColumnPredicate {
public:
    LegacyBinaryCmpPredicate(const TypeInfoPtr& type_info, ColumnId id, Slice value)
            : ColumnPredicate(type_info, id), _zero_padded_str(value.data, value.size), _value(_zero_padded_str) {}

    ~LegacyBinaryCmpPredicate() override = default;

    template <typename Op>
    void t_evaluate(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const {
        const auto& v = GetStorageContainer<TYPE_VARCHAR>::get_data(column);
        auto* sel = selection;
        if (!column->has_null()) {
            for (size_t i = from; i < to; i++) {
                sel[i] = Op::apply(sel[i], static_cast<uint8_t>(_eval(v[i], _value)));
            }
        } else {
            const uint8_t* is_null = down_cast<const NullableColumn*>(column)->immutable_null_column_data().data();
            for (size_t i = from; i < to; i++) {
                sel[i] = Op::apply(sel[i], static_cast<uint8_t>((!is_null[i]) && _eval(v[i], _value)));
            }
        }
    }

    Status evaluate(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const override {
        t_evaluate<ColumnPredicateAssignOp>(column, selection, from, to);
        return Status::OK();
    }

    Status evaluate_and(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const override {
        t_evaluate<ColumnPredicateAndOp>(column, selection, from, to);
        return Status::OK();
    }

    Status evaluate_or(const Column* column, uint8_t* selection, uint16_t from, uint16_t to) const override {
        t_evaluate<ColumnPredicateOrOp>(column, selection, from, to);
        return Status::OK();
    }

    StatusOr<uint16_t> evaluate_branchless(const Column* column, uint16_t* sel, uint16_t sel_size) const override {
        const BinaryColumn* binary_column =
                column->is_nullable()
                        ? down_cast<const BinaryColumn*>(down_cast<const NullableColumn*>(column)->data_column().get())
                        : down_cast<const BinaryColumn*>(column);

        uint16_t new_size = 0;
        if (!column->has_null()) {
            for (uint16_t i = 0; i < sel_size; ++i) {
                uint16_t data_idx = sel[i];
                sel[new_size] = data_idx;
                new_size += _eval(binary_column->get_slice(data_idx), _value);
            }
        } else {
            const uint8_t* is_null = down_cast<const NullableColumn*>(column)->immutable_null_column_data().data();
            for (uint16_t i = 0; i < sel_size; ++i) {
                uint16_t data_idx = sel[i];
                sel[new_size] = data_idx;
                new_size += !is_null[data_idx] && _eval(binary_column->get_slice(data_idx), _value);
            }
        }
        return new_size;
    }

    PredicateType type() const override { return IsNe ? PredicateType::kNE : PredicateType::kEQ; }

    Datum value() const override { return Datum(Slice(_zero_padded_str)); }

    std::vector<Datum> values() const override { return {Datum(_value)}; }

    bool can_vectorized() const override { return false; }

    Status convert_to(const ColumnPredicate** output, const TypeInfoPtr& target_type_info,
                      ObjectPool* /*obj_pool*/) const override {
        if (target_type_info->type() == TYPE_VARCHAR) {
            *output = this;
            return Status::OK();
        }
        return Status::NotSupported("LegacyBinaryCmpPredicate convert_to");
    }

private:
    static inline bool _eval(const Slice& lhs, const Slice& rhs) {
        if constexpr (IsNe) {
            return lhs != rhs;
        } else {
            return lhs == rhs;
        }
    }

    std::string _zero_padded_str;
    Slice _value;
};

std::vector<uint8_t> make_shuffled_mask(size_t n, int pct, std::mt19937_64& rng) {
    std::vector<uint8_t> mask(n, 0);
    const size_t count = std::min(n, (n * static_cast<size_t>(pct) + 50) / 100);
    std::fill_n(mask.begin(), count, 1);
    std::shuffle(mask.begin(), mask.end(), rng);
    return mask;
}

std::string random_alnum(size_t len, std::mt19937_64& rng) {
    static constexpr char kChars[] = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    std::uniform_int_distribution<size_t> dist(0, sizeof(kChars) - 2);
    std::string s(len, '0');
    for (size_t i = 0; i < len; ++i) {
        s[i] = kChars[dist(rng)];
    }
    return s;
}

BinaryColumn::Ptr make_fixed16_account_column(int match_pct, uint64_t seed, std::string* out_target) {
    *out_target = "acct_0123456789a";
    CHECK_EQ(16u, out_target->size());

    std::mt19937_64 rng(seed);
    const auto is_match = make_shuffled_mask(kChunkSize, match_pct, rng);
    auto col = BinaryColumn::create();
    col->reserve(kChunkSize);
    for (size_t i = 0; i < kChunkSize; ++i) {
        if (is_match[i]) {
            col->append(Slice(*out_target));
        } else {
            std::string val;
            do {
                val = "acct_" + random_alnum(11, rng);
            } while (val == *out_target);
            col->append(Slice(val));
        }
    }
    return col;
}

BinaryColumn::Ptr make_fixed36_uuid_column(int match_pct, uint64_t seed, std::string* out_target) {
    static constexpr char kHex[] = "0123456789abcdef";
    *out_target = "550e8400-e29b-41d4-a716-446655440000";
    CHECK_EQ(36u, out_target->size());

    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<size_t> hex_dist(0, 15);
    const auto is_match = make_shuffled_mask(kChunkSize, match_pct, rng);
    auto col = BinaryColumn::create();
    col->reserve(kChunkSize);
    for (size_t i = 0; i < kChunkSize; ++i) {
        if (is_match[i]) {
            col->append(Slice(*out_target));
        } else {
            std::string val = *out_target;
            do {
                const size_t start = (i % 10 == 0) ? 9 : 0; // 10% share first 9B prefix
                for (size_t j = start; j < val.size(); ++j) {
                    if (val[j] != '-') {
                        val[j] = kHex[hex_dist(rng)];
                    }
                }
            } while (val == *out_target);
            col->append(Slice(val));
        }
    }
    return col;
}

BinaryColumn::Ptr make_varlen_column(size_t target_len, int match_pct, uint64_t seed, std::string* out_target) {
    std::mt19937_64 rng(seed);
    *out_target = random_alnum(target_len, rng);
    std::uniform_int_distribution<size_t> len_dist(4, 64);
    const auto is_match = make_shuffled_mask(kChunkSize, match_pct, rng);
    auto col = BinaryColumn::create();
    col->reserve(kChunkSize);
    for (size_t i = 0; i < kChunkSize; ++i) {
        if (is_match[i]) {
            col->append(Slice(*out_target));
        } else {
            std::string val;
            do {
                val = random_alnum(len_dist(rng), rng);
            } while (val == *out_target);
            col->append(Slice(val));
        }
    }
    return col;
}

NullableColumn::Ptr wrap_with_nulls(const ColumnPtr& data_col, int null_pct, uint64_t seed) {
    std::mt19937_64 rng(seed);
    const auto nulls = make_shuffled_mask(data_col->size(), null_pct, rng);
    auto null_col = NullColumn::create();
    null_col->append_numbers(nulls.data(), nulls.size());
    return NullableColumn::create(data_col, std::move(null_col));
}

ChunkPtr make_chunk_with_cids(Columns cols) {
    Chunk::SlotHashMap slot_map;
    for (size_t i = 0; i < cols.size(); ++i) {
        slot_map[static_cast<SlotId>(i)] = i;
    }
    auto chunk = std::make_shared<Chunk>(std::move(cols), std::move(slot_map));
    for (size_t i = 0; i < chunk->num_columns(); ++i) {
        chunk->_cid_to_index[static_cast<ColumnId>(i)] = i;
    }
    return chunk;
}

std::unique_ptr<ColumnPredicate> make_legacy_pred(bool is_ne, ColumnId cid, const std::string& target) {
    auto type_info = get_type_info(TYPE_VARCHAR);
    if (is_ne) {
        return std::make_unique<LegacyBinaryCmpPredicate<true>>(type_info, cid, Slice(target));
    }
    return std::make_unique<LegacyBinaryCmpPredicate<false>>(type_info, cid, Slice(target));
}

std::unique_ptr<ColumnPredicate> make_simd_pred(bool is_ne, ColumnId cid, const std::string& target) {
    auto type_info = get_type_info(TYPE_VARCHAR);
    if (is_ne) {
        return std::unique_ptr<ColumnPredicate>(new_column_ne_predicate(type_info, cid, Slice(target)));
    }
    return std::unique_ptr<ColumnPredicate>(new_column_eq_predicate(type_info, cid, Slice(target)));
}

void verify_single_pred_parity(const Column* col, const ColumnPredicate* legacy_pred,
                               const ColumnPredicate* simd_pred) {
    CHECK(!legacy_pred->can_vectorized());
    CHECK(simd_pred->can_vectorized());

    std::vector<uint8_t> expected_sel(kChunkSize, 0);
    std::vector<uint8_t> actual_sel(kChunkSize, 0);
    std::vector<uint16_t> idx_buf(kChunkSize, 0);

    const std::vector<const ColumnPredicate*> legacy_vec = {legacy_pred};
    const std::vector<const ColumnPredicate*> simd_vec = {simd_pred};
    CHECK(compound_and_predicates_evaluate(legacy_vec, col, expected_sel.data(), idx_buf.data(), 0, kChunkSize).ok());
    CHECK(compound_and_predicates_evaluate(simd_vec, col, actual_sel.data(), idx_buf.data(), 0, kChunkSize).ok());

    const size_t expected_cnt = std::count(expected_sel.begin(), expected_sel.end(), 1);
    const size_t actual_cnt = std::count(actual_sel.begin(), actual_sel.end(), 1);
    CHECK_EQ(expected_cnt, actual_cnt);
    CHECK(expected_sel == actual_sel);
}

void run_single_pred_bench(benchmark::State& state, const Column* col, const ColumnPredicate* pred) {
    const std::vector<const ColumnPredicate*> preds = {pred};
    std::vector<uint8_t> selection(kChunkSize, 0);
    std::vector<uint16_t> selected_idx(kChunkSize, 0);
    for (auto _ : state) {
        Status st = compound_and_predicates_evaluate(preds, col, selection.data(), selected_idx.data(), 0, kChunkSize);
        benchmark::DoNotOptimize(st);
        benchmark::DoNotOptimize(selection.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kChunkSize);
}

// ============================================================================
// 1. Fixed-length 16B account IDs (EQ and NE) at {0%, 1%, 10%, 50%}
// ============================================================================

template <bool IsNe, bool UseSimd>
void BM_Fixed16(benchmark::State& state) {
    const int selectivity = static_cast<int>(state.range(0));
    std::string target;
    auto col = make_fixed16_account_column(selectivity, kBaseSeed + 100 + selectivity, &target);
    auto legacy_pred = make_legacy_pred(IsNe, 0, target);
    auto simd_pred = make_simd_pred(IsNe, 0, target);
    verify_single_pred_parity(col.get(), legacy_pred.get(), simd_pred.get());

    const ColumnPredicate* active_pred = UseSimd ? simd_pred.get() : legacy_pred.get();
    run_single_pred_bench(state, col.get(), active_pred);
}

BENCHMARK(BM_Fixed16<false, false>)->Name("BM_Fixed16_Eq_ScalarBaseline")->Arg(0)->Arg(1)->Arg(10)->Arg(50);
BENCHMARK(BM_Fixed16<false, true>)->Name("BM_Fixed16_Eq_Simd")->Arg(0)->Arg(1)->Arg(10)->Arg(50);
BENCHMARK(BM_Fixed16<true, false>)->Name("BM_Fixed16_Ne_ScalarBaseline")->Arg(0)->Arg(1)->Arg(10)->Arg(50);
BENCHMARK(BM_Fixed16<true, true>)->Name("BM_Fixed16_Ne_Simd")->Arg(0)->Arg(1)->Arg(10)->Arg(50);

// ============================================================================
// 2. Fixed-length 36B UUIDs (EQ and NE) at {0%, 1%, 10%, 50%}
// ============================================================================

template <bool IsNe, bool UseSimd>
void BM_Fixed36(benchmark::State& state) {
    const int selectivity = static_cast<int>(state.range(0));
    std::string target;
    auto col = make_fixed36_uuid_column(selectivity, kBaseSeed + 200 + selectivity, &target);
    auto legacy_pred = make_legacy_pred(IsNe, 0, target);
    auto simd_pred = make_simd_pred(IsNe, 0, target);
    verify_single_pred_parity(col.get(), legacy_pred.get(), simd_pred.get());

    const ColumnPredicate* active_pred = UseSimd ? simd_pred.get() : legacy_pred.get();
    run_single_pred_bench(state, col.get(), active_pred);
}

BENCHMARK(BM_Fixed36<false, false>)->Name("BM_Fixed36_Eq_ScalarBaseline")->Arg(0)->Arg(1)->Arg(10)->Arg(50);
BENCHMARK(BM_Fixed36<false, true>)->Name("BM_Fixed36_Eq_Simd")->Arg(0)->Arg(1)->Arg(10)->Arg(50);
BENCHMARK(BM_Fixed36<true, false>)->Name("BM_Fixed36_Ne_ScalarBaseline")->Arg(0)->Arg(1)->Arg(10)->Arg(50);
BENCHMARK(BM_Fixed36<true, true>)->Name("BM_Fixed36_Ne_Simd")->Arg(0)->Arg(1)->Arg(10)->Arg(50);

// ============================================================================
// 3. Variable-length strings (4-64B, target lengths 8B, 20B, 48B) at {0%, 1%, 10%, 50%}
// ============================================================================

template <bool UseSimd>
void BM_VarLen(benchmark::State& state) {
    const size_t target_len = static_cast<size_t>(state.range(0));
    const int selectivity = static_cast<int>(state.range(1));
    std::string target;
    auto col = make_varlen_column(target_len, selectivity, kBaseSeed + 300 + target_len * 100 + selectivity, &target);
    auto legacy_pred = make_legacy_pred(false, 0, target);
    auto simd_pred = make_simd_pred(false, 0, target);
    verify_single_pred_parity(col.get(), legacy_pred.get(), simd_pred.get());

    const ColumnPredicate* active_pred = UseSimd ? simd_pred.get() : legacy_pred.get();
    run_single_pred_bench(state, col.get(), active_pred);
}

BENCHMARK(BM_VarLen<false>)->Name("BM_VarLen_Eq_ScalarBaseline")->ArgsProduct({{8, 20, 48}, {0, 1, 10, 50}});
BENCHMARK(BM_VarLen<true>)->Name("BM_VarLen_Eq_Simd")->ArgsProduct({{8, 20, 48}, {0, 1, 10, 50}});

// ============================================================================
// 4. Multi-predicate AND (WHERE workspace_id = ? AND page_id = ?) at 1% and 10%
// ============================================================================

PredicateTree build_and_tree(const ColumnPredicate* ws_pred, const ColumnPredicate* page_pred) {
    PredicateAndNode root;
    // Insert page_pred first then ws_pred so std::unordered_map visits kWorkspaceCid first;
    // verify below so the 1%/10% selective predicate is always evaluated first.
    root.add_child(PredicateColumnNode(page_pred));
    root.add_child(PredicateColumnNode(ws_pred));
    CHECK_EQ(kWorkspaceCid, root.col_children_map().begin()->first);
    return PredicateTree::create(std::move(root));
}

struct MultiAndFixture {
    ColumnPtr ws_col;
    ColumnPtr page_col;
    ChunkPtr chunk;
    std::string ws_target;
    std::string page_target;
    std::unique_ptr<ColumnPredicate> legacy_ws;
    std::unique_ptr<ColumnPredicate> legacy_page;
    std::unique_ptr<ColumnPredicate> simd_ws;
    std::unique_ptr<ColumnPredicate> simd_page;
    PredicateTree legacy_tree;
    PredicateTree simd_tree;
};

MultiAndFixture make_multi_and_fixture(int ws_selectivity_pct) {
    MultiAndFixture f;
    f.ws_col = make_varlen_column(20, ws_selectivity_pct, kBaseSeed + 400 + ws_selectivity_pct, &f.ws_target);
    f.page_col = make_varlen_column(21, 50, kBaseSeed + 450 + ws_selectivity_pct, &f.page_target);
    f.chunk = make_chunk_with_cids({f.ws_col, f.page_col});

    f.legacy_ws = make_legacy_pred(false, kWorkspaceCid, f.ws_target);
    f.legacy_page = make_legacy_pred(false, kPageCid, f.page_target);
    f.simd_ws = make_simd_pred(false, kWorkspaceCid, f.ws_target);
    f.simd_page = make_simd_pred(false, kPageCid, f.page_target);

    f.legacy_tree = build_and_tree(f.legacy_ws.get(), f.legacy_page.get());
    f.simd_tree = build_and_tree(f.simd_ws.get(), f.simd_page.get());

    // Parity check across PredicateTree and direct evaluate + evaluate_and.
    std::vector<uint8_t> sel_legacy_tree(kChunkSize, 0);
    std::vector<uint8_t> sel_simd_tree(kChunkSize, 0);
    std::vector<uint8_t> sel_legacy_direct(kChunkSize, 0);
    std::vector<uint8_t> sel_simd_direct(kChunkSize, 0);

    CHECK(f.legacy_tree.evaluate(f.chunk.get(), sel_legacy_tree.data()).ok());
    CHECK(f.simd_tree.evaluate(f.chunk.get(), sel_simd_tree.data()).ok());
    CHECK(f.legacy_ws->evaluate(f.ws_col.get(), sel_legacy_direct.data(), 0, kChunkSize).ok());
    CHECK(f.legacy_page->evaluate_and(f.page_col.get(), sel_legacy_direct.data(), 0, kChunkSize).ok());
    CHECK(f.simd_ws->evaluate(f.ws_col.get(), sel_simd_direct.data(), 0, kChunkSize).ok());
    CHECK(f.simd_page->evaluate_and(f.page_col.get(), sel_simd_direct.data(), 0, kChunkSize).ok());

    const size_t cnt_legacy = std::count(sel_legacy_tree.begin(), sel_legacy_tree.end(), 1);
    const size_t cnt_simd = std::count(sel_simd_tree.begin(), sel_simd_tree.end(), 1);
    CHECK_EQ(cnt_legacy, cnt_simd);
    CHECK(sel_legacy_tree == sel_simd_tree);
    CHECK(sel_legacy_tree == sel_legacy_direct);
    CHECK(sel_simd_tree == sel_simd_direct);
    return f;
}

template <bool UseSimd>
void BM_MultiAnd_PredicateTree(benchmark::State& state) {
    const int ws_sel = static_cast<int>(state.range(0));
    auto f = make_multi_and_fixture(ws_sel);
    const PredicateTree& tree = UseSimd ? f.simd_tree : f.legacy_tree;
    std::vector<uint8_t> selection(kChunkSize, 0);
    for (auto _ : state) {
        Status st = tree.evaluate(f.chunk.get(), selection.data());
        benchmark::DoNotOptimize(st);
        benchmark::DoNotOptimize(selection.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kChunkSize);
}

template <bool UseSimd>
void BM_MultiAnd_EvalAnd(benchmark::State& state) {
    const int ws_sel = static_cast<int>(state.range(0));
    auto f = make_multi_and_fixture(ws_sel);
    const ColumnPredicate* ws_pred = UseSimd ? f.simd_ws.get() : f.legacy_ws.get();
    const ColumnPredicate* page_pred = UseSimd ? f.simd_page.get() : f.legacy_page.get();
    std::vector<uint8_t> selection(kChunkSize, 0);
    for (auto _ : state) {
        Status st1 = ws_pred->evaluate(f.ws_col.get(), selection.data(), 0, kChunkSize);
        Status st2 = page_pred->evaluate_and(f.page_col.get(), selection.data(), 0, kChunkSize);
        benchmark::DoNotOptimize(st1);
        benchmark::DoNotOptimize(st2);
        benchmark::DoNotOptimize(selection.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * kChunkSize);
}

BENCHMARK(BM_MultiAnd_PredicateTree<false>)->Name("BM_MultiAnd_PredicateTree_ScalarBaseline")->Arg(1)->Arg(10);
BENCHMARK(BM_MultiAnd_PredicateTree<true>)->Name("BM_MultiAnd_PredicateTree_Simd")->Arg(1)->Arg(10);
BENCHMARK(BM_MultiAnd_EvalAnd<false>)->Name("BM_MultiAnd_EvalAnd_ScalarBaseline")->Arg(1)->Arg(10);
BENCHMARK(BM_MultiAnd_EvalAnd<true>)->Name("BM_MultiAnd_EvalAnd_Simd")->Arg(1)->Arg(10);

// ============================================================================
// 5. Nullable columns (5% nulls) and direct evaluate_branchless (10% and 100%)
// ============================================================================

template <bool IsNe, bool UseSimd>
void BM_Nullable5Pct(benchmark::State& state) {
    const int selectivity = static_cast<int>(state.range(0));
    std::string target;
    auto data_col = make_fixed16_account_column(selectivity, kBaseSeed + 500 + selectivity, &target);
    auto col = wrap_with_nulls(data_col, 5, kBaseSeed + 550 + selectivity);
    auto legacy_pred = make_legacy_pred(IsNe, 0, target);
    auto simd_pred = make_simd_pred(IsNe, 0, target);
    verify_single_pred_parity(col.get(), legacy_pred.get(), simd_pred.get());

    const ColumnPredicate* active_pred = UseSimd ? simd_pred.get() : legacy_pred.get();
    run_single_pred_bench(state, col.get(), active_pred);
}

BENCHMARK(BM_Nullable5Pct<false, false>)->Name("BM_Nullable5Pct_Eq_ScalarBaseline")->Arg(10);
BENCHMARK(BM_Nullable5Pct<false, true>)->Name("BM_Nullable5Pct_Eq_Simd")->Arg(10);
BENCHMARK(BM_Nullable5Pct<true, false>)->Name("BM_Nullable5Pct_Ne_ScalarBaseline")->Arg(10);
BENCHMARK(BM_Nullable5Pct<true, true>)->Name("BM_Nullable5Pct_Ne_Simd")->Arg(10);

template <bool IsNe, bool UseSimd>
void BM_Branchless(benchmark::State& state) {
    const int input_pct = static_cast<int>(state.range(0));
    std::string target;
    auto col = make_fixed16_account_column(10, kBaseSeed + 600 + input_pct, &target);
    auto legacy_pred = make_legacy_pred(IsNe, 0, target);
    auto simd_pred = make_simd_pred(IsNe, 0, target);

    std::vector<uint16_t> init_sel;
    if (input_pct >= 100) {
        init_sel.resize(kChunkSize);
        std::iota(init_sel.begin(), init_sel.end(), static_cast<uint16_t>(0));
    } else {
        std::mt19937_64 rng(kBaseSeed + 650 + input_pct);
        const auto mask = make_shuffled_mask(kChunkSize, input_pct, rng);
        for (uint16_t i = 0; i < kChunkSize; ++i) {
            if (mask[i]) {
                init_sel.push_back(i);
            }
        }
    }
    const uint16_t sel_size = static_cast<uint16_t>(init_sel.size());

    // Parity check before loop.
    std::vector<uint16_t> legacy_out = init_sel;
    std::vector<uint16_t> simd_out = init_sel;
    auto legacy_res = legacy_pred->evaluate_branchless(col.get(), legacy_out.data(), sel_size);
    auto simd_res = simd_pred->evaluate_branchless(col.get(), simd_out.data(), sel_size);
    CHECK(legacy_res.ok());
    CHECK(simd_res.ok());
    CHECK_EQ(legacy_res.value(), simd_res.value());
    legacy_out.resize(legacy_res.value());
    simd_out.resize(simd_res.value());
    CHECK(legacy_out == simd_out);

    const ColumnPredicate* active_pred = UseSimd ? simd_pred.get() : legacy_pred.get();
    std::vector<uint16_t> work_sel(sel_size);
    for (auto _ : state) {
        std::memcpy(work_sel.data(), init_sel.data(), sel_size * sizeof(uint16_t));
        auto res = active_pred->evaluate_branchless(col.get(), work_sel.data(), sel_size);
        benchmark::DoNotOptimize(res);
        benchmark::DoNotOptimize(work_sel.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * sel_size);
}

BENCHMARK(BM_Branchless<false, false>)->Name("BM_Branchless_Eq_ScalarBaseline")->Arg(10)->Arg(100);
BENCHMARK(BM_Branchless<false, true>)->Name("BM_Branchless_Eq_Simd")->Arg(10)->Arg(100);
BENCHMARK(BM_Branchless<true, false>)->Name("BM_Branchless_Ne_ScalarBaseline")->Arg(10)->Arg(100);
BENCHMARK(BM_Branchless<true, true>)->Name("BM_Branchless_Ne_Simd")->Arg(10)->Arg(100);

} // namespace
} // namespace starrocks

BENCHMARK_MAIN();
