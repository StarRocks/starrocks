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

// hll_sketch_agg(x) must give the same bytes as hll_union(hll_hash(x)) in every phase.

#include "exprs/agg/hll_sketch_agg.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "column/object_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/aggregate_state_allocator.h"
#include "exprs/function_context.h"
#include "exprs/hyperloglog_functions.h"
#include "runtime/mem_pool.h"
#include "runtime/memory/counting_allocator.h"
#include "testutil/function_utils.h"
#include "types/hll.h"

namespace starrocks {

namespace {

std::string to_bytes(const HyperLogLog& hll) {
    std::string buf(hll.max_serialized_size(), '\0');
    size_t n = hll.serialize(reinterpret_cast<uint8_t*>(buf.data()));
    buf.resize(n);
    return buf;
}

class AggState {
public:
    AggState(FunctionContext* ctx, const AggregateFunction* fn) : _ctx(ctx), _fn(fn) {
        _state = _pool.allocate_aligned(fn->size(), fn->alignof_size());
        _fn->create(_ctx, _state);
    }
    ~AggState() { _fn->destroy(_ctx, _state); }
    AggDataPtr get() { return _state; }

private:
    FunctionContext* _ctx;
    const AggregateFunction* _fn;
    MemPool _pool;
    AggDataPtr _state;
};

// One input row: std::nullopt is SQL NULL.
using Row = std::optional<std::string>;

ColumnPtr make_input(const std::vector<Row>& rows, bool nullable) {
    auto data = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (const auto& r : rows) {
        if (r.has_value()) {
            data->append(Slice(*r));
            nulls->append(0);
        } else {
            data->append_default();
            nulls->append(1);
        }
    }
    if (!nullable) {
        return ColumnPtr(std::move(data));
    }
    return ColumnPtr(NullableColumn::create(std::move(data), std::move(nulls)));
}

} // namespace

class HllSketchAggTest : public testing::Test {
public:
    void SetUp() override {
        _utils = std::make_unique<FunctionUtils>();
        _ctx = _utils->get_fn_ctx();
        _allocator = std::make_unique<CountingAllocatorWithHook>();
        tls_agg_state_allocator = _allocator.get();
        _union = get_aggregate_function("hll_union", TYPE_HLL, TYPE_HLL, false);
        _union_nullable = get_aggregate_function("hll_union", TYPE_HLL, TYPE_HLL, true);
        _sketch = get_aggregate_function("hll_sketch_agg", TYPE_VARCHAR, TYPE_HLL, false);
        _sketch_nullable = get_aggregate_function("hll_sketch_agg", TYPE_VARCHAR, TYPE_HLL, true);
        ASSERT_NE(nullptr, _union);
        ASSERT_NE(nullptr, _sketch);
        ASSERT_NE(nullptr, _sketch_nullable);
    }
    void TearDown() override {
        tls_agg_state_allocator = nullptr;
        _allocator.reset();
        _utils.reset();
    }

protected:
    // hll_hash(x) as the scalar function computes it, const columns unpacked as the aggregator does.
    ColumnPtr hll_hash(const ColumnPtr& input) {
        Columns args{input};
        ColumnPtr hashed = HyperloglogFunctions::hll_hash(_ctx, args).value();
        return ColumnHelper::unpack_and_duplicate_const_column(input->size(), std::move(hashed));
    }

    // Reference: hll_union(hll_hash(x)) in one phase.
    std::string reference(const ColumnPtr& input) {
        ColumnPtr hashed = hll_hash(input);
        AggState st(_ctx, _union);
        const Column* cols[] = {hashed.get()};
        _union->update_batch_single_state(_ctx, hashed->size(), cols, st.get());
        auto out = HyperLogLogColumn::create();
        _union->finalize_to_column(_ctx, st.get(), out.get());
        return to_bytes(*out->get_object(0));
    }

    enum class Api { kSingleState, kBatch, kSelectively, kRowByRow };

    // hll_sketch_agg(x) in one phase, through one of the update entry points.
    std::string sketch(const ColumnPtr& input, Api api, bool nullable_output = false) {
        const AggregateFunction* fn = input->is_nullable() ? _sketch_nullable : _sketch;
        ColumnPtr col = ColumnHelper::unpack_and_duplicate_const_column(input->size(), input);
        AggState st(_ctx, fn);
        const Column* cols[] = {col.get()};
        size_t n = col->size();
        switch (api) {
        case Api::kSingleState:
            fn->update_batch_single_state(_ctx, n, cols, st.get());
            break;
        case Api::kBatch: {
            std::vector<AggDataPtr> states(n, st.get());
            fn->update_batch(_ctx, n, 0, cols, states.data());
            break;
        }
        case Api::kSelectively: {
            std::vector<AggDataPtr> states(n, st.get());
            Filter filter(n, 0);
            fn->update_batch_selectively(_ctx, n, 0, cols, states.data(), filter);
            break;
        }
        case Api::kRowByRow:
            for (size_t i = 0; i < n; ++i) {
                fn->update(_ctx, cols, st.get(), i);
            }
            break;
        }
        if (nullable_output) {
            auto out = NullableColumn::create(HyperLogLogColumn::create(), NullColumn::create());
            fn->finalize_to_column(_ctx, st.get(), out.get());
            EXPECT_EQ(1, out->size());
            EXPECT_FALSE(out->is_null(0));
            auto* data = down_cast<HyperLogLogColumn*>(out->data_column_raw_ptr());
            return to_bytes(*data->get_object(0));
        }
        auto out = HyperLogLogColumn::create();
        fn->finalize_to_column(_ctx, st.get(), out.get());
        return to_bytes(*out->get_object(0));
    }

    // Both functions in two phases: |parts| local states, each serialized, then merged into one global state with
    // the global function |merge_fn| (hll_union, as the plan's merge phase uses it, or hll_sketch_agg itself).
    std::string two_phase(const ColumnPtr& input, size_t parts, bool use_sketch, const AggregateFunction* merge_fn) {
        size_t n = input->size();
        auto intermediate = HyperLogLogColumn::create();
        for (size_t p = 0; p < parts; ++p) {
            size_t begin = n * p / parts;
            size_t end = n * (p + 1) / parts;
            MutableColumnPtr mpart = input->clone_empty();
            mpart->append(*input, begin, end - begin);
            ColumnPtr part(std::move(mpart));
            ColumnPtr col = use_sketch ? part : hll_hash(part);
            const AggregateFunction* fn = use_sketch ? (part->is_nullable() ? _sketch_nullable : _sketch) : _union;
            AggState st(_ctx, fn);
            const Column* cols[] = {col.get()};
            fn->update_batch_single_state(_ctx, col->size(), cols, st.get());
            fn->serialize_to_column(_ctx, st.get(), intermediate.get());
        }
        AggState global(_ctx, merge_fn);
        merge_fn->merge_batch_single_state(_ctx, global.get(), intermediate.get(), 0, intermediate->size());
        auto out = HyperLogLogColumn::create();
        merge_fn->finalize_to_column(_ctx, global.get(), out.get());
        return to_bytes(*out->get_object(0));
    }

    void expect_parity(const std::vector<Row>& rows, const std::string& what) {
        for (bool nullable : {false, true}) {
            bool has_null = std::any_of(rows.begin(), rows.end(), [](const Row& r) { return !r.has_value(); });
            if (has_null && !nullable) {
                continue;
            }
            ColumnPtr input = make_input(rows, nullable);
            std::string expected = reference(input);
            _types_seen.insert(expected[0]);
            for (Api api : {Api::kSingleState, Api::kBatch, Api::kSelectively, Api::kRowByRow}) {
                ASSERT_EQ(expected, sketch(input, api)) << what << " nullable=" << nullable << " api=" << (int)api;
            }
            ASSERT_EQ(expected, sketch(input, Api::kBatch, true)) << what << " nullable output";
            for (size_t parts : {2, 3, 7}) {
                std::string expected2 = two_phase(input, parts, false, _union);
                ASSERT_EQ(expected2, two_phase(input, parts, true, _union)) << what << " parts=" << parts;
                ASSERT_EQ(expected2, two_phase(input, parts, true, _sketch)) << what << " parts=" << parts;
                // merge order may change an explicit set's byte order, never its content or the registers
                HyperLogLog a{Slice(expected2)};
                HyperLogLog b{Slice(expected)};
                ASSERT_EQ(a.estimate_cardinality(), b.estimate_cardinality()) << what;
            }
        }
    }

    std::unique_ptr<FunctionUtils> _utils;
    FunctionContext* _ctx = nullptr;
    std::unique_ptr<CountingAllocatorWithHook> _allocator;
    const AggregateFunction* _union = nullptr;
    const AggregateFunction* _union_nullable = nullptr;
    const AggregateFunction* _sketch = nullptr;
    const AggregateFunction* _sketch_nullable = nullptr;
    std::set<char> _types_seen;
};

TEST_F(HllSketchAggTest, cardinalities_all_encodings) {
    std::mt19937 rng(42);
    // around the explicit limit (160), the sparse/full encoding switch (4096 non-zero registers, ~4.6k values),
    // and large sets
    for (size_t n : {0,    1,    2,    3,    100,  159,  160,  161,   162,    320,   321,
                     1000, 3000, 4000, 4500, 4700, 5000, 6000, 10000, 100000, 250000}) {
        std::vector<Row> rows;
        for (size_t i = 0; i < n; ++i) {
            rows.emplace_back("v" + std::to_string(i));
        }
        expect_parity(rows, "distinct n=" + std::to_string(n));
        // with duplicates, shuffled
        std::vector<Row> dup = rows;
        for (size_t i = 0; i < n; i += 3) {
            dup.emplace_back("v" + std::to_string(i));
        }
        std::shuffle(dup.begin(), dup.end(), rng);
        expect_parity(dup, "dup shuffled n=" + std::to_string(n));
    }
    // every encoding was produced: empty, explicit, sparse, full
    EXPECT_EQ((std::set<char>{HLL_DATA_EMPTY, HLL_DATA_EXPLICIT, HLL_DATA_SPARSE, HLL_DATA_FULL}), _types_seen);
}

// A duplicate arriving when the explicit set holds exactly 160 values keeps the explicit set, as in hll_union.
TEST_F(HllSketchAggTest, duplicate_at_full_explicit_set) {
    std::vector<Row> rows;
    for (int i = 0; i < 160; ++i) {
        rows.emplace_back("k" + std::to_string(i));
    }
    rows.emplace_back("k0");
    rows.emplace_back("k159");
    ColumnPtr input = make_input(rows, false);
    std::string expected = reference(input);
    ASSERT_EQ(HLL_DATA_EXPLICIT, expected[0]);
    ASSERT_EQ(160, (uint8_t)expected[1]);
    for (Api api : {Api::kSingleState, Api::kBatch, Api::kSelectively, Api::kRowByRow}) {
        ASSERT_EQ(expected, sketch(input, api));
    }
    // HyperLogLog::update(), which the function uses, keeps the full explicit set on a duplicate too
    HyperLogLog by_update;
    for (const auto& r : rows) {
        by_update.update(HllSketchAggAggregateFunction::hash_value(Slice(*r)));
    }
    ASSERT_EQ(expected, to_bytes(by_update));
    // then one more distinct value promotes both
    rows.emplace_back("k160");
    expect_parity(rows, "161 after duplicates");
}

TEST_F(HllSketchAggTest, nulls_and_empty_strings) {
    expect_parity({std::nullopt}, "one null");
    expect_parity({std::nullopt, std::nullopt, std::nullopt}, "all null");
    expect_parity({std::string("")}, "one empty string");
    expect_parity({std::string(""), std::string(""), std::nullopt}, "empty strings and null");
    expect_parity({std::nullopt, std::string(""), std::string("a"), std::nullopt, std::string("a")}, "mixed");
    std::vector<Row> rows;
    for (int i = 0; i < 5000; ++i) {
        if (i % 7 == 0) {
            rows.emplace_back(std::nullopt);
        } else {
            rows.emplace_back(i % 11 == 0 ? std::string("") : "x" + std::to_string(i));
        }
    }
    expect_parity(rows, "nulls among 5000");

    // NULL input still gives a non-null, empty HLL (hll_hash(NULL) is an empty HLL), never NULL
    ColumnPtr all_null = make_input({std::nullopt, std::nullopt}, true);
    ASSERT_EQ(std::string(1, (char)HLL_DATA_EMPTY), sketch(all_null, Api::kBatch, true));
    // empty string hashes to one value
    HyperLogLog empty_str{Slice(sketch(make_input({std::string("")}, false), Api::kBatch))};
    ASSERT_EQ(1, empty_str.estimate_cardinality());
}

TEST_F(HllSketchAggTest, const_and_long_strings) {
    // a constant argument, unpacked as the aggregator does
    auto data = BinaryColumn::create();
    data->append(Slice("constant"));
    ColumnPtr c = ConstColumn::create(std::move(data), 1000);
    ASSERT_EQ(reference(c), sketch(c, Api::kSingleState));
    ASSERT_EQ(reference(c), sketch(c, Api::kBatch));

    // long strings: 64 KiB +- 1, 1 MiB
    std::vector<Row> rows;
    for (size_t len : {65535, 65536, 65537, 1 << 20}) {
        for (char ch : {'a', 'b'}) {
            rows.emplace_back(std::string(len, ch));
        }
    }
    rows.emplace_back(std::string(1 << 20, 'a'));
    expect_parity(rows, "long strings");
}

// Streaming pre-aggregation: rows passed through as intermediate HLLs, then merged by the global hll_union.
TEST_F(HllSketchAggTest, convert_to_serialize_format) {
    std::vector<Row> rows;
    for (int i = 0; i < 3000; ++i) {
        rows.emplace_back(i % 5 == 0 ? Row(std::nullopt) : Row("s" + std::to_string(i % 997)));
    }
    for (bool nullable_dst : {false, true}) {
        ColumnPtr input = make_input(rows, true);
        // hll_union passes the hll_hash column through
        ColumnPtr hashed = hll_hash(input);
        Columns sketch_src{input};
        MutableColumnPtr dst;
        if (nullable_dst) {
            dst = NullableColumn::create(HyperLogLogColumn::create(), NullColumn::create());
        } else {
            dst = HyperLogLogColumn::create();
        }
        _sketch_nullable->convert_to_serialize_format(_ctx, sketch_src, input->size(), dst);
        ASSERT_EQ(input->size(), dst->size());
        const HyperLogLogColumn* converted = down_cast<const HyperLogLogColumn*>(
                nullable_dst ? down_cast<NullableColumn*>(dst.get())->data_column_raw_ptr() : dst.get());
        const auto* expected_col = down_cast<const HyperLogLogColumn*>(hashed.get());
        for (size_t i = 0; i < input->size(); ++i) {
            ASSERT_FALSE(dst->is_null(i));
            ASSERT_EQ(to_bytes(*expected_col->get_object(i)), to_bytes(*converted->get_object(i))) << i;
        }
        // merged by the global phase
        AggState a(_ctx, _union_nullable);
        AggState b(_ctx, _union);
        _union_nullable->merge_batch_single_state(_ctx, a.get(), dst.get(), 0, dst->size());
        _union->merge_batch_single_state(_ctx, b.get(), hashed.get(), 0, hashed->size());
        auto out_a = NullableColumn::create(HyperLogLogColumn::create(), NullColumn::create());
        auto out_b = HyperLogLogColumn::create();
        _union_nullable->finalize_to_column(_ctx, a.get(), out_a.get());
        _union->finalize_to_column(_ctx, b.get(), out_b.get());
        ASSERT_EQ(to_bytes(*out_b->get_object(0)),
                  to_bytes(*down_cast<HyperLogLogColumn*>(out_a->data_column_raw_ptr())->get_object(0)));
    }
}

// A sketch built now merges with a stored one (e.g. an MV column written by hll_union(hll_hash())) exactly as two
// hll_union sketches do.
TEST_F(HllSketchAggTest, merge_with_persisted_sketch) {
    for (int stored_n : {0, 50, 160, 2000, 50000}) {
        for (int new_n : {0, 1, 120, 3000, 70000}) {
            std::vector<Row> stored_rows, new_rows;
            for (int i = 0; i < stored_n; ++i) stored_rows.emplace_back("u" + std::to_string(i));
            for (int i = 0; i < new_n; ++i) new_rows.emplace_back("u" + std::to_string(i + stored_n / 2));
            // the stored bytes, as hll_union(hll_hash()) wrote them, read back from storage
            HyperLogLog stored{Slice(reference(make_input(stored_rows, false)))};
            HyperLogLog fresh_ref{Slice(reference(make_input(new_rows, false)))};
            HyperLogLog fresh_new{Slice(sketch(make_input(new_rows, false), Api::kBatch))};
            HyperLogLog m1 = stored;
            m1.merge(fresh_ref);
            HyperLogLog m2 = stored;
            m2.merge(fresh_new);
            ASSERT_EQ(to_bytes(m1), to_bytes(m2)) << stored_n << " " << new_n;
        }
    }
}

TEST_F(HllSketchAggTest, nullable_intermediate_and_reset) {
    // a NULL intermediate row is skipped by merge
    auto inter = NullableColumn::create(HyperLogLogColumn::create(), NullColumn::create());
    inter->append_nulls(1);
    HyperLogLog one(HllSketchAggAggregateFunction::hash_value(Slice("a")));
    down_cast<HyperLogLogColumn*>(inter->data_column_raw_ptr())->append(&one);
    inter->null_column_data().push_back(0);
    AggState st(_ctx, _sketch_nullable);
    _sketch_nullable->merge_batch_single_state(_ctx, st.get(), inter.get(), 0, 2);
    auto out = HyperLogLogColumn::create();
    _sketch_nullable->finalize_to_column(_ctx, st.get(), out.get());
    ASSERT_EQ(to_bytes(one), to_bytes(*out->get_object(0)));

    // reset gives an empty state that builds the same bytes again
    std::vector<Row> rows;
    for (int i = 0; i < 300; ++i) rows.emplace_back("r" + std::to_string(i % 150));
    ColumnPtr input = make_input(rows, false);
    AggState st2(_ctx, _sketch);
    const Column* cols[] = {input.get()};
    _sketch->update_batch_single_state(_ctx, input->size(), cols, st2.get());
    _sketch->reset(_ctx, {}, st2.get());
    _sketch->update_batch_single_state(_ctx, input->size(), cols, st2.get());
    auto out2 = HyperLogLogColumn::create();
    _sketch->finalize_to_column(_ctx, st2.get(), out2.get());
    ASSERT_EQ(reference(input), to_bytes(*out2->get_object(0)));
}

namespace {

// States for several groups, laid out as the aggregator lays them out: the function's state sits at |offset| inside
// each group's block.
class GroupStates {
public:
    GroupStates(FunctionContext* ctx, const AggregateFunction* fn, size_t groups, size_t offset)
            : _ctx(ctx), _fn(fn), _offset(offset) {
        for (size_t g = 0; g < groups; ++g) {
            AggDataPtr block = _pool.allocate_aligned(offset + fn->size(), std::max<size_t>(16, fn->alignof_size()));
            _fn->create(_ctx, block + offset);
            _blocks.push_back(block);
        }
    }
    ~GroupStates() {
        for (AggDataPtr block : _blocks) {
            _fn->destroy(_ctx, block + _offset);
        }
    }
    AggDataPtr block(size_t g) const { return _blocks[g]; }
    AggDataPtr state(size_t g) const { return _blocks[g] + _offset; }

private:
    FunctionContext* _ctx;
    const AggregateFunction* _fn;
    size_t _offset;
    MemPool _pool;
    std::vector<AggDataPtr> _blocks;
};

std::string finalize_bytes(FunctionContext* ctx, const AggregateFunction* fn, ConstAggDataPtr state, bool nullable) {
    if (nullable) {
        auto out = NullableColumn::create(HyperLogLogColumn::create(), NullColumn::create());
        fn->finalize_to_column(ctx, state, out.get());
        EXPECT_FALSE(out->is_null(0));
        return to_bytes(*down_cast<HyperLogLogColumn*>(out->data_column_raw_ptr())->get_object(0));
    }
    auto out = HyperLogLogColumn::create();
    fn->finalize_to_column(ctx, state, out.get());
    return to_bytes(*out->get_object(0));
}

} // namespace

// The batch entry points the aggregator uses with many groups: every row updates the state of its own group at a
// non-zero offset, some rows are filtered out, intermediate rows are merged into several states, and window frames.
TEST_F(HllSketchAggTest, several_states_filter_merge_and_frames) {
    constexpr size_t kGroups = 5;
    constexpr size_t kOffset = 24;
    // per group: below, at and just above the 160 values of an explicit set, then larger
    const size_t distinct[kGroups] = {50, 160, 161, 300, 400};
    std::vector<Row> rows;
    std::vector<size_t> group_of;
    size_t counter[kGroups] = {0};
    for (size_t i = 0; i < 2000; ++i) {
        size_t g = (i * 7) % kGroups;
        group_of.push_back(g);
        size_t c = counter[g]++;
        rows.emplace_back(i % 13 == 0 ? Row(std::nullopt)
                                      : Row("g" + std::to_string(g) + "-" + std::to_string(c % distinct[g])));
    }
    const size_t n = rows.size();
    ColumnPtr input = make_input(rows, true);
    const Column* cols[] = {input.get()};
    Filter filter(n);
    for (size_t i = 0; i < n; ++i) {
        filter[i] = (i % 3 == 0) ? 1 : 0; // 1 skips the row
    }
    auto rows_of = [&](size_t g, bool filtered) {
        std::vector<Row> subset;
        for (size_t i = 0; i < n; ++i) {
            if (group_of[i] == g && !(filtered && filter[i])) subset.push_back(rows[i]);
        }
        return make_input(subset, true);
    };

    for (bool selectively : {false, true}) {
        GroupStates groups(_ctx, _sketch_nullable, kGroups, kOffset);
        std::vector<AggDataPtr> states(n);
        for (size_t i = 0; i < n; ++i) states[i] = groups.block(group_of[i]);
        if (selectively) {
            _sketch_nullable->update_batch_selectively(_ctx, n, kOffset, cols, states.data(), filter);
        } else {
            _sketch_nullable->update_batch(_ctx, n, kOffset, cols, states.data());
        }
        for (size_t g = 0; g < kGroups; ++g) {
            ASSERT_EQ(reference(rows_of(g, selectively)), finalize_bytes(_ctx, _sketch_nullable, groups.state(g), true))
                    << "group " << g << " selectively=" << selectively;
        }
    }

    // merge_batch of one intermediate HLL per row into several states gives what hll_union's merge gives
    ColumnPtr intermediate = hll_hash(input);
    GroupStates sketch_groups(_ctx, _sketch, kGroups, kOffset);
    GroupStates union_groups(_ctx, _union, kGroups, kOffset);
    std::vector<AggDataPtr> sketch_states(n), union_states(n);
    for (size_t i = 0; i < n; ++i) {
        sketch_states[i] = sketch_groups.block(group_of[i]);
        union_states[i] = union_groups.block(group_of[i]);
    }
    _sketch->merge_batch(_ctx, n, kOffset, intermediate.get(), sketch_states.data());
    _union->merge_batch(_ctx, n, kOffset, intermediate.get(), union_states.data());
    for (size_t g = 0; g < kGroups; ++g) {
        std::string expected = finalize_bytes(_ctx, _union, union_groups.state(g), false);
        ASSERT_EQ(expected, finalize_bytes(_ctx, _sketch, sketch_groups.state(g), false)) << "merge group " << g;
        ASSERT_EQ(reference(rows_of(g, false)), expected) << "merge group " << g;
    }

    // window frames over the rows in input order
    for (auto [begin, end] : std::vector<std::pair<int64_t, int64_t>>{{0, 1}, {10, 200}, {0, 2000}, {1839, 2000}}) {
        AggState st(_ctx, _sketch_nullable);
        _sketch_nullable->update_batch_single_state_with_frame(_ctx, st.get(), cols, begin, end, begin, end);
        std::vector<Row> subset(rows.begin() + begin, rows.begin() + end);
        ASSERT_EQ(reference(make_input(subset, true)), finalize_bytes(_ctx, _sketch_nullable, st.get(), true))
                << "frame " << begin << "-" << end;
    }
}

} // namespace starrocks
