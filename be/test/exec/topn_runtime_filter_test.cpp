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

#include <gtest/gtest.h>

#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exec/agg_runtime_filter_builder.h"
#include "exec/aggregator.h"
#include "exec/chunks_sorter.h"
#include "exec/chunks_sorter_heap_sort.h"
#include "exec/chunks_sorter_topn.h"
#include "exprs/agg/count.h"
#include "exprs/column_ref.h"
#include "exprs/expr_executor.h"
#include "exprs/min_max_predicate.h"
#include "formats/orc/orc_chunk_reader.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {

template <typename Type>
class TopNRuntimeFilterTest : public testing::Test {
protected:
    static constexpr LogicalType LT = Type::value;
    using T = RunTimeCppType<LT>;
    using RF = MinMaxRuntimeFilter<LT>;
    using DataColumn = RunTimeColumnType<LT>;
    static constexpr auto SORTER = RF::ComparisonMode::SORTER;
    ObjectPool pool;

    static T nan() { return std::numeric_limits<T>::quiet_NaN(); }
    static T inf() { return std::numeric_limits<T>::infinity(); }
    static std::vector<T> values() { return {-inf(), T{-10}, -T{0}, T{0}, T{10}, T{20}, inf(), nan(), -nan()}; }
    static ColumnPtr column(const std::vector<T>& values) {
        auto col = DataColumn::create();
        for (T value : values) {
            col->append(value);
        }
        return col;
    }
    static ColumnPtr nullable_column(const std::vector<T>& values) {
        auto col = NullableColumn::create(DataColumn::create(), NullColumn::create());
        for (T value : values) {
            col->append_datum(Datum(value));
        }
        col->append_nulls(1);
        return col;
    }
    // Build through the non-template production entry point. Instantiating the
    // builder here can replace the production copy whose counters CI collects.
    StatusOr<RF*> published_filter(const ColumnPtr& key, bool asc, bool closed, bool null_first = false) {
        TQueryOptions options;
        options.batch_size = 1024;
        auto state = std::make_shared<RuntimeState>(TUniqueId{}, options, TQueryGlobals{}, nullptr);
        state->init_instance_mem_tracker();
        std::vector<std::unique_ptr<ColumnRef>> refs;
        refs.emplace_back(std::make_unique<ColumnRef>(TypeDescriptor(LT), 0));
        if (closed) {
            refs.emplace_back(std::make_unique<ColumnRef>(TypeDescriptor(TYPE_INT), 1));
        }
        std::vector<ExprContext*> exprs;
        for (auto& ref : refs) {
            exprs.push_back(new ExprContext(ref.get()));
        }
        DeferOp close([&]() {
            for (auto* expr : exprs) {
                expr->close(state.get());
                delete expr;
            }
        });
        RETURN_IF_ERROR(ExprExecutor::prepare(exprs, state.get()));
        RETURN_IF_ERROR(ExprExecutor::open(exprs, state.get()));
        std::vector<bool> orders{asc}, nulls{null_first};
        auto input = std::make_shared<Chunk>();
        input->append_column(key, 0);
        if (closed) {
            orders.push_back(true);
            nulls.push_back(false);
            auto ids = Int32Column::create();
            for (size_t i = 0; i < key->size(); ++i) {
                ids->append(0);
            }
            input->append_column(ids, 1);
        }
        ChunksSorterHeapSort sorter(state.get(), &exprs, &orders, &nulls, "", 0, 1);
        sorter.setup_runtime(state.get(), pool.add(new RuntimeProfile("filter builder test", false)),
                             pool.add(new MemTracker(1L << 62, "filter builder test", nullptr)));
        RETURN_IF_ERROR(sorter.update(state.get(), input));
        auto* filters = sorter.runtime_filters(&pool);
        if (filters == nullptr) {
            return static_cast<RF*>(nullptr);
        }
        if (filters->size() != 1) {
            return Status::InternalError("Expected one published TopN filter");
        }
        return down_cast<RF*>(filters->front());
    }
    RF* cutoff(T value, bool asc, bool closed, bool null_first = false) {
        return published_filter(column({value}), asc, closed, null_first).value();
    }
    void expect_filter(RF* rf, const ColumnPtr& col, const std::vector<uint8_t>& expected) {
        RuntimeFilter::RunningContext ctx;
        ctx.use_merged_selection = false;
        rf->evaluate(col.get(), &ctx);
        EXPECT_EQ(expected, std::vector<uint8_t>(ctx.selection.begin(), ctx.selection.end()));

        std::vector<uint32_t> hashes;
        std::vector<uint16_t> sel(expected.size()), out(expected.size()), wanted;
        for (uint16_t i = 0; i < expected.size(); ++i) {
            sel[i] = i;
            if (expected[i]) {
                wanted.push_back(i);
            }
        }
        uint16_t count = rf->evaluate(col.get(), hashes, sel.data(), sel.size(), out.data());
        out.resize(count);
        EXPECT_EQ(wanted, out);
        std::vector<uint8_t> mask(expected.size(), 1);
        rf->evaluate(col.get(), hashes, mask.data(), 0, mask.size());
        EXPECT_EQ(expected, mask);
    }

    struct Aggregation {
        using Map = SerializedKeyAggHashMap<PhmapSeed1>;
        using Count = CountAggregateFunction<false>;
        static constexpr size_t COUNT_OFFSET = sizeof(typename Map::KeyType);

        RuntimeState state;
        RuntimeProfile profile{"aggregation topn test"};
        AggStatistics statistics{&profile};
        MemPool memory;
        Count count;
        RuntimeFilterBuildDescriptor descriptor;
        AggregatorPtr aggregator;
        Buffer<AggDataPtr> states;

        Aggregation(bool asc, size_t limit, bool nullable = false) {
            state.set_chunk_size(1024);
            // Seed the real grouping map without the descriptor table needed by prepare().
            aggregator = std::make_shared<Aggregator>(std::make_shared<AggregatorParams>());
            aggregator->_state = &state;
            aggregator->_is_closed = true;
            aggregator->_pool = std::make_unique<ObjectPool>();
            aggregator->_group_by_types = {ColumnType{TypeDescriptor(LT), nullable}};
            aggregator->_hash_map_variant.init(&state, AggHashMapVariant::Type::phase1_slice, &statistics);
            descriptor._runtime_filter_type = TRuntimeFilterBuildType::TOPN_FILTER;
            descriptor._build_expr_order = 0;
            descriptor._is_asc = asc;
            descriptor._limit = limit;
        }

        Map& map() { return *std::get<std::unique_ptr<Map>>(aggregator->_hash_map_variant.get_value()); }

        struct AllocateCount {
            Aggregation* owner;
            AggDataPtr operator()(const typename Map::KeyType& key) {
                auto* data = owner->memory.allocate(COUNT_OFFSET + sizeof(AggregateCountFunctionState<false>));
                memcpy(data, &key, sizeof(key));
                owner->count.create(nullptr, data + COUNT_OFFSET);
                return data;
            }
            AggDataPtr operator()(std::nullptr_t) { return operator()(typename Map::KeyType{}); }
        };

        void append(const ColumnPtr& input) {
            Columns columns{input};
            states.resize(input->size());
            Filter new_groups;
            map().build_hash_map_with_selection_and_allocation(input->size(), columns, &memory, AllocateCount{this},
                                                               &states, &new_groups);
            if (auto* builder = aggregator->topn_runtime_filter_builder()) {
                builder->update(columns, new_groups);
            }
            for (size_t i = 0; i < input->size(); ++i) {
                count.update(nullptr, nullptr, states[i] + COUNT_OFFSET, i);
            }
        }

        RF* build() { return down_cast<RF*>(aggregator->build_topn_filters(&state, &descriptor)); }

        std::vector<std::pair<T, int64_t>> groups() {
            typename Map::ResultVector keys;
            std::vector<int64_t> counts;
            for (const auto& [key, data] : map().hash_map) {
                keys.push_back(key);
                counts.push_back(Count::data(data + COUNT_OFFSET).count);
            }
            auto columns = aggregator->create_group_by_columns(keys.size());
            map().insert_keys_to_columns(keys, columns, keys.size());
            std::vector<std::pair<T, int64_t>> result;
            for (size_t i = 0; i < keys.size(); ++i) {
                if (!columns[0]->is_null(i)) {
                    result.emplace_back(columns[0]->get(i).template get<T>(), counts[i]);
                }
            }
            return result;
        }
    };

    using Row = std::pair<T, int32_t>;
    StatusOr<std::vector<Row>> run_topn(bool heap, bool asc, bool filtering, const std::vector<Row>& initial,
                                        const std::vector<Row>& later, bool secondary = false,
                                        TTopNType::type topn_type = TTopNType::ROW_NUMBER,
                                        int64_t* internally_filtered_rows = nullptr) {
        TQueryOptions options;
        options.batch_size = 1024;
        auto state = std::make_shared<RuntimeState>(TUniqueId{}, options, TQueryGlobals{}, nullptr);
        state->init_instance_mem_tracker();
        std::vector<std::unique_ptr<ColumnRef>> refs;
        refs.emplace_back(std::make_unique<ColumnRef>(TypeDescriptor(LT), 0));
        if (secondary) {
            refs.emplace_back(std::make_unique<ColumnRef>(TypeDescriptor(TYPE_INT), 1));
        }
        std::vector<ExprContext*> exprs;
        for (auto& ref : refs) {
            exprs.push_back(new ExprContext(ref.get()));
        }
        DeferOp close([&]() {
            for (auto* expr : exprs) {
                expr->close(state.get());
                delete expr;
            }
        });
        RETURN_IF_ERROR(ExprExecutor::prepare(exprs, state.get()));
        RETURN_IF_ERROR(ExprExecutor::open(exprs, state.get()));
        std::vector<bool> orders{asc}, nulls{false};
        if (secondary) {
            orders.push_back(true);
            nulls.push_back(false);
        }
        std::unique_ptr<ChunksSorter> sorter;
        if (heap) {
            sorter = std::make_unique<ChunksSorterHeapSort>(state.get(), &exprs, &orders, &nulls, "", 0, 1);
        } else {
            sorter = std::make_unique<ChunksSorterTopn>(state.get(), &exprs, &orders, &nulls, "", 0, 1, topn_type, 1);
        }
        auto* profile = pool.add(new RuntimeProfile("topn test", false));
        sorter->setup_runtime(state.get(), profile, pool.add(new MemTracker(1L << 62, "topn test", nullptr)));
        auto chunk = [](const std::vector<Row>& rows) {
            auto data = DataColumn::create();
            auto ids = Int32Column::create();
            for (const auto& [value, id] : rows) {
                data->append(value);
                ids->append(id);
            }
            return std::make_shared<Chunk>(Columns{std::move(data), std::move(ids)},
                                           Chunk::SlotHashMap{{0, 0}, {1, 1}});
        };
        RETURN_IF_ERROR(sorter->update(state.get(), chunk(initial)));
        auto next = chunk(later);
        if (filtering) {
            auto* filters = sorter->runtime_filters(&pool);
            if (filters == nullptr || filters->size() != 1) {
                return Status::InternalError("TopN filter not published");
            }
            RuntimeFilter::RunningContext ctx;
            ctx.use_merged_selection = false;
            filters->front()->evaluate(next->get_column_by_index(0).get(), &ctx);
            next->filter(ctx.selection);
        }
        if (!next->is_empty()) {
            RETURN_IF_ERROR(sorter->update(state.get(), next));
        }
        if (internally_filtered_rows != nullptr) {
            auto* counter = profile->get_counter("SortFilterRows");
            if (counter == nullptr) {
                return Status::InternalError("Heap prefilter counter missing");
            }
            *internally_filtered_rows = counter->value();
        }
        RETURN_IF_ERROR(sorter->done(state.get()));
        std::vector<Row> result;
        bool eos = false;
        while (!eos) {
            ChunkPtr output;
            RETURN_IF_ERROR(sorter->get_next(&output, &eos));
            if (output == nullptr) {
                continue;
            }
            for (size_t i = 0; i < output->num_rows(); ++i) {
                result.emplace_back(output->get_column_by_index(0)->get(i).template get<T>(),
                                    output->get_column_by_index(1)->get(i).get_int32());
            }
        }
        return result;
    }
};
using FloatFilterTypes = testing::Types<std::integral_constant<LogicalType, TYPE_FLOAT>,
                                        std::integral_constant<LogicalType, TYPE_DOUBLE>>;
TYPED_TEST_SUITE(TopNRuntimeFilterTest, FloatFilterTypes);

TYPED_TEST(TopNRuntimeFilterTest, FiniteCutoffs) {
    using T = typename TestFixture::T;
    auto col = this->column(this->values());
    for (bool closed : {false, true}) {
        this->expect_filter(this->cutoff(T{10}, false, closed), col, {0, 0, 0, 0, uint8_t(closed), 1, 1, 1, 1});
        this->expect_filter(this->cutoff(T{10}, true, closed), col, {1, 1, 1, 1, uint8_t(closed), 0, 0, 0, 0});
    }
}

TYPED_TEST(TopNRuntimeFilterTest, NaNCutoffs) {
    auto col = this->column(this->values());
    for (bool closed : {false, true}) {
        auto* desc = this->cutoff(this->nan(), false, closed);
        EXPECT_FALSE(desc->is_empty_range());
        this->expect_filter(desc, col, {0, 0, 0, 0, 0, 0, 0, uint8_t(closed), uint8_t(closed)});
        auto* asc = this->cutoff(this->nan(), true, closed);
        EXPECT_TRUE(asc->is_full_range());
        this->expect_filter(asc, col, {1, 1, 1, 1, 1, 1, 1, uint8_t(closed), uint8_t(closed)});
    }
}

TYPED_TEST(TopNRuntimeFilterTest, BoundUpdates) {
    using T = typename TestFixture::T;
    auto* asc = this->cutoff(this->nan(), true, false);
    size_t version = asc->rf_version();
    detail::SortRuntimeFilterUpdater{}.template operator()<TestFixture::LT>(asc, this->column({T{10}}), 0, true, false,
                                                                            false);
    EXPECT_GT(asc->rf_version(), version);
    this->expect_filter(asc, this->column(this->values()), {1, 1, 1, 1, 0, 0, 0, 0, 0});
    auto* desc = this->cutoff(T{10}, false, true);
    version = desc->rf_version();
    detail::SortRuntimeFilterUpdater{}.template operator()<TestFixture::LT>(desc, this->column({this->nan()}), 0, false,
                                                                            false, true);
    EXPECT_GT(desc->rf_version(), version);
    this->expect_filter(desc, this->column(this->values()), {0, 0, 0, 0, 0, 0, 0, 1, 1});
    version = desc->rf_version();
    detail::SortRuntimeFilterUpdater{}.template operator()<TestFixture::LT>(desc, this->column({-this->nan()}), 0,
                                                                            false, false, true);
    EXPECT_EQ(version, desc->rf_version());
}

TYPED_TEST(TopNRuntimeFilterTest, CopiesEmptyRangesAndIntersection) {
    using T = typename TestFixture::T;
    using RF = typename TestFixture::RF;
    auto* full = RF::create_with_full_range_without_null(&this->pool, TestFixture::SORTER);
    EXPECT_TRUE(full->is_full_range());
    this->expect_filter(full, this->column(this->values()), std::vector<uint8_t>(9, 1));
    RF copy(*this->cutoff(T{10}, true, false));
    EXPECT_TRUE(copy.uses_sorter_comparator());
    auto* empty = down_cast<RF*>(copy.create_empty(&this->pool));
    EXPECT_TRUE(empty->uses_sorter_comparator());
    EXPECT_TRUE(empty->is_empty_range());
    this->expect_filter(empty, this->column(this->values()), std::vector<uint8_t>(9, 0));
    auto* lower = this->cutoff(T{0}, false, true);
    copy.intersect(lower);
    this->expect_filter(&copy, this->column(this->values()), {0, 0, 1, 1, 0, 0, 0, 0, 0});
    empty->insert(this->nan());
    empty->merge(this->cutoff(T{10}, false, true));
    this->expect_filter(empty, this->column(this->values()), {0, 0, 0, 0, 1, 1, 1, 1, 1});
}

TYPED_TEST(TopNRuntimeFilterTest, NullCutoffs) {
    auto null = this->nullable_column({});
    auto input = this->nullable_column(this->values());
    ASSIGN_OR_ASSERT_FAIL(auto* only_null, this->published_filter(null, true, true, true));
    EXPECT_TRUE(only_null->uses_sorter_comparator());
    this->expect_filter(only_null, input, {0, 0, 0, 0, 0, 0, 0, 0, 0, 1});
    ASSIGN_OR_ASSERT_FAIL(auto* empty, this->published_filter(null, false, false, true));
    this->expect_filter(empty, input, std::vector<uint8_t>(10, 0));
    ASSIGN_OR_ASSERT_FAIL(auto* no_filter, this->published_filter(null, false, true, false));
    EXPECT_EQ(nullptr, no_filter);
    ASSIGN_OR_ASSERT_FAIL(auto* full, this->published_filter(null, false, false, false));
    EXPECT_TRUE(full->is_full_range());
    this->expect_filter(full, input, {1, 1, 1, 1, 1, 1, 1, 1, 1, 0});
}

TYPED_TEST(TopNRuntimeFilterTest, NullFirstUpdatesKeepComparisonMode) {
    using T = typename TestFixture::T;
    auto null = this->nullable_column({});
    auto input = this->nullable_column(this->values());
    for (bool asc : {false, true}) {
        for (bool closed : {false, true}) {
            auto* rf = this->cutoff(T{10}, asc, closed, true);
            detail::SortRuntimeFilterUpdater{}.template operator()<TestFixture::LT>(rf, null, 0, asc, true, closed);
            EXPECT_TRUE(rf->uses_sorter_comparator());
            EXPECT_TRUE(rf->is_empty_range());
            this->expect_filter(rf, input, {0, 0, 0, 0, 0, 0, 0, 0, 0, uint8_t(closed)});
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, RangeCombinationKeepsExistingFlags) {
    using T = typename TestFixture::T;
    using RF = typename TestFixture::RF;
    for (auto mode : {RF::ComparisonMode::IEEE, TestFixture::SORTER}) {
        auto* closed = RF::template create_with_range<true>(&this->pool, T{10}, true, mode);
        auto* open = RF::template create_with_range<true>(&this->pool, T{10}, false, true, mode);
        closed->intersect(open);
        EXPECT_TRUE(closed->left_close_interval());
        EXPECT_FALSE(closed->has_null());
        closed->merge(open);
        EXPECT_TRUE(closed->left_close_interval());
        EXPECT_FALSE(closed->has_null());
        open->merge(closed);
        EXPECT_FALSE(open->left_close_interval());
        EXPECT_TRUE(open->has_null());
    }
}

TYPED_TEST(TopNRuntimeFilterTest, NullableRowsAndConstantNaN) {
    using T = typename TestFixture::T;
    auto input = this->nullable_column(this->values());
    for (bool null_first : {false, true}) {
        auto* rf = this->cutoff(T{10}, false, false, null_first);
        this->expect_filter(rf, input, {0, 0, 0, 0, 0, 1, 1, 1, 1, uint8_t(null_first)});
    }
    auto constant = ConstColumn::create(this->column({this->nan()}), 3);
    RuntimeFilter::RunningContext ctx;
    ctx.use_merged_selection = false;
    this->cutoff(T{10}, false, false)->evaluate(constant.get(), &ctx);
    EXPECT_EQ(std::vector<uint8_t>({1, 1, 1}), std::vector<uint8_t>(ctx.selection.begin(), ctx.selection.end()));
    auto null = ColumnHelper::create_const_null_column(3);
    for (bool null_first : {false, true}) {
        this->cutoff(T{10}, false, false, null_first)->evaluate(null.get(), &ctx);
        EXPECT_EQ(std::vector<uint8_t>(3, uint8_t(null_first)),
                  std::vector<uint8_t>(ctx.selection.begin(), ctx.selection.end()));
    }
}

TYPED_TEST(TopNRuntimeFilterTest, SelectionMaskPreservesEarlierFiltering) {
    using T = typename TestFixture::T;
    auto* rf = this->cutoff(T{10}, false, false);
    auto col = this->column(this->values());
    std::vector<uint8_t> mask{1, 1, 1, 1, 1, 0, 1, 1, 1};
    rf->evaluate(col.get(), std::vector<uint32_t>{}, mask.data(), 1, 8);
    EXPECT_EQ(std::vector<uint8_t>({1, 0, 0, 0, 0, 0, 1, 1, 1}), mask);
}

TYPED_TEST(TopNRuntimeFilterTest, JoinModeRemainsIEEE) {
    using T = typename TestFixture::T;
    using RF = typename TestFixture::RF;
    auto* rf = RF::template create_with_range<true>(&this->pool, T{10}, true);
    EXPECT_FALSE(rf->uses_sorter_comparator());
    this->expect_filter(rf, this->column(this->values()), {0, 0, 0, 0, 1, 1, 1, 1, 1});
    ComposedRuntimeBloomFilter<TestFixture::LT> join_filter;
    EXPECT_FALSE(join_filter.min_max_filter().uses_sorter_comparator());
}

TYPED_TEST(TopNRuntimeFilterTest, IEEEOpenAndClosedBoundsKeepNaN) {
    using T = typename TestFixture::T;
    using RF = typename TestFixture::RF;
    auto input = this->column({-this->inf(), T{10}, T{15}, T{20}, this->inf(), this->nan()});
    for (bool left_closed : {false, true}) {
        for (bool right_closed : {false, true}) {
            auto* rf = RF::template create_with_range<true>(&this->pool, T{10}, left_closed);
            auto* upper = RF::template create_with_range<false>(&this->pool, T{20}, right_closed);
            rf->intersect(upper);
            rf->set_right_close_interval(right_closed);
            this->expect_filter(rf, input, {0, uint8_t(left_closed), 1, uint8_t(right_closed), 0, 1});
            EXPECT_TRUE(rf->evaluate_min_max(this->nan()));
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, IEEEInitialNaNThresholdIsUnbounded) {
    using RF = typename TestFixture::RF;
    auto input = this->column(this->values());
    for (bool closed : {false, true}) {
        auto* lower = RF::template create_with_range<true>(&this->pool, this->nan(), closed);
        auto* upper = RF::template create_with_range<false>(&this->pool, this->nan(), closed);
        EXPECT_FALSE(lower->uses_sorter_comparator());
        EXPECT_FALSE(upper->uses_sorter_comparator());
        EXPECT_TRUE(lower->is_full_range());
        EXPECT_TRUE(upper->is_full_range());
        this->expect_filter(lower, input, std::vector<uint8_t>(9, 1));
        this->expect_filter(upper, input, std::vector<uint8_t>(9, 1));
    }
}

TYPED_TEST(TopNRuntimeFilterTest, InsertAndUpdatePreserveIEEEBehavior) {
    using T = typename TestFixture::T;
    using RF = typename TestFixture::RF;
    RF ieee;
    ieee.insert(T{10});
    ieee.insert(this->nan());
    EXPECT_EQ(T{10}, ieee.min());
    EXPECT_EQ(T{10}, ieee.max());
    ieee.insert(T{20});
    EXPECT_EQ(T{10}, ieee.min());
    EXPECT_EQ(T{20}, ieee.max());

    auto* lower = RF::template create_with_range<true>(&this->pool, T{10}, true);
    auto* upper = RF::template create_with_range<false>(&this->pool, T{10}, true);
    size_t version = lower->rf_version();
    lower->template update_min_max<true>(this->nan());
    EXPECT_EQ(T{10}, lower->min());
    EXPECT_EQ(version, lower->rf_version());
    version = upper->rf_version();
    upper->template update_min_max<false>(this->nan());
    EXPECT_EQ(T{10}, upper->max());
    EXPECT_EQ(version, upper->rf_version());

    RF sorter(TestFixture::SORTER);
    sorter.insert(this->nan());
    sorter.insert(-this->inf());
    EXPECT_EQ(-this->inf(), sorter.min());
    EXPECT_TRUE(std::isnan(sorter.max()));
}

TYPED_TEST(TopNRuntimeFilterTest, SkipIEEEPredicateAndStatisticsConversion) {
    using T = typename TestFixture::T;
    auto* rf = this->cutoff(T{10}, false, false);
    EXPECT_EQ(nullptr, MinMaxPredicateBuilder(&this->pool, 0, rf).template operator()<TestFixture::LT>());
    T min = 1, max = 5;
    EXPECT_FALSE(rf->filter_zonemap_with_min_max(&min, &max));
    auto* ieee = TestFixture::RF::template create_with_range<true>(&this->pool, T{10}, true);
    EXPECT_TRUE(ieee->filter_zonemap_with_min_max(&min, &max));
    EXPECT_NE(nullptr, MinMaxPredicateBuilder(&this->pool, 0, ieee).template operator()<TestFixture::LT>());
    SlotDescriptor slot(0, "d", TypeDescriptor(TestFixture::LT));
    OrcChunkReader reader(1024, {&slot});
    auto builder = orc::SearchArgumentFactory::newBuilder();
    EXPECT_FALSE(reader._add_runtime_filter(0, &slot, rf, builder));
    EXPECT_TRUE(reader._add_runtime_filter(0, &slot, ieee, builder));
}

TYPED_TEST(TopNRuntimeFilterTest, LateRowsAgreeWithUnfilteredTopN) {
    using T = typename TestFixture::T;
    using Row = typename TestFixture::Row;
    for (bool heap : {false, true}) {
        for (bool asc : {false, true}) {
            SCOPED_TRACE(testing::Message() << "heap=" << heap << ", ascending=" << asc);
            std::vector<Row> initial = asc ? std::vector<Row>{{this->nan(), 1}, {this->nan(), 2}}
                                           : std::vector<Row>{{T{10}, 1}, {T{5}, 2}};
            std::vector<Row> later =
                    asc ? std::vector<Row>{{T{10}, 3}, {T{20}, 4}} : std::vector<Row>{{this->nan(), 3}, {T{20}, 4}};
            ASSIGN_OR_ASSERT_FAIL(auto baseline, this->run_topn(heap, asc, false, initial, later));
            ASSIGN_OR_ASSERT_FAIL(auto filtered, this->run_topn(heap, asc, true, initial, later));
            ASSERT_EQ(1, baseline.size());
            ASSERT_EQ(1, filtered.size());
            EXPECT_EQ(0, SorterComparator<T>::compare(baseline[0].first, filtered[0].first));
            EXPECT_EQ(baseline[0].second, filtered[0].second);
            if (asc) {
                EXPECT_EQ(T{10}, filtered[0].first);
            } else {
                EXPECT_TRUE(std::isnan(filtered[0].first));
            }
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, HeapPrefilterHandlesNonNullableNaNAndInfinity) {
    using T = typename TestFixture::T;
    using Row = typename TestFixture::Row;
    const std::vector<Row> initial{{T{10}, 0}};
    const std::vector<Row> later{{this->nan(), 1}, {-this->inf(), 2}, {T{10}, 3},
                                 {T{5}, 4},        {T{20}, 5},        {this->inf(), 6}};
    for (bool asc : {false, true}) {
        int64_t filtered_rows = -1;
        // Feed the whole later chunk into the sorter: an external runtime
        // filter must not remove rows before the heap's internal prefilter.
        ASSIGN_OR_ASSERT_FAIL(auto result, this->run_topn(true, asc, false, initial, later, false,
                                                          TTopNType::ROW_NUMBER, &filtered_rows));
        ASSERT_EQ(1, result.size());
        EXPECT_EQ(asc ? 4 : 3, filtered_rows);
        EXPECT_EQ(asc ? 2 : 1, result[0].second);
        if (asc) {
            EXPECT_EQ(-this->inf(), result[0].first);
        } else {
            EXPECT_TRUE(std::isnan(result[0].first));
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, LateNaNTiesRespectSecondaryKey) {
    for (bool heap : {false, true}) {
        for (bool asc : {false, true}) {
            ASSIGN_OR_ASSERT_FAIL(auto baseline, this->run_topn(heap, asc, false, {{this->nan(), 9}, {this->nan(), 8}},
                                                                {{this->nan(), 1}}, true));
            ASSIGN_OR_ASSERT_FAIL(auto filtered, this->run_topn(heap, asc, true, {{this->nan(), 9}, {this->nan(), 8}},
                                                                {{this->nan(), 1}}, true));
            ASSERT_EQ(1, filtered.size());
            ASSERT_EQ(1, baseline.size());
            EXPECT_EQ(1, filtered[0].second);
            EXPECT_EQ(baseline[0].second, filtered[0].second);
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, RankKeepsLateNaNTies) {
    ASSIGN_OR_ASSERT_FAIL(auto baseline, this->run_topn(false, false, false, {{this->nan(), 9}, {this->nan(), 8}},
                                                        {{this->nan(), 1}}, false, TTopNType::RANK));
    ASSIGN_OR_ASSERT_FAIL(auto filtered, this->run_topn(false, false, true, {{this->nan(), 9}, {this->nan(), 8}},
                                                        {{this->nan(), 1}}, false, TTopNType::RANK));
    EXPECT_EQ(3, baseline.size());
    EXPECT_EQ(baseline.size(), filtered.size());
    for (const auto& row : filtered) {
        EXPECT_TRUE(std::isnan(row.first));
    }
}

TYPED_TEST(TopNRuntimeFilterTest, AggregationDescendingLateNaN) {
    using T = typename TestFixture::T;
    for (bool nullable : {false, true}) {
        typename TestFixture::Aggregation aggregation(false, 1, nullable);
        auto input = [&](const std::vector<T>& values) {
            return nullable ? this->nullable_column(values) : this->column(values);
        };
        aggregation.append(input({T{10}, T{5}}));
        auto* rf = aggregation.build();
        ASSERT_NE(nullptr, rf);
        EXPECT_TRUE(rf->uses_sorter_comparator());
        std::vector<uint8_t> before{0, 0, 0, 0, 1, 1, 1, 1, 1};
        std::vector<uint8_t> after{0, 0, 0, 0, 0, 0, 0, 1, 1};
        if (nullable) {
            before.push_back(1);
            after.push_back(1);
        }
        this->expect_filter(rf, input(this->values()), before);
        size_t version = rf->rf_version();
        aggregation.append(input({this->nan()}));
        EXPECT_TRUE(std::isnan(rf->min()));
        EXPECT_GT(rf->rf_version(), version);
        this->expect_filter(rf, input(this->values()), after);
    }
}

TYPED_TEST(TopNRuntimeFilterTest, AggregationAscendingInitialNaNs) {
    using T = typename TestFixture::T;
    for (bool nullable : {false, true}) {
        typename TestFixture::Aggregation aggregation(true, 1, nullable);
        auto input = [&](const std::vector<T>& values) {
            return nullable ? this->nullable_column(values) : this->column(values);
        };
        aggregation.append(input({this->nan(), -this->nan()}));
        auto* rf = aggregation.build();
        ASSERT_NE(nullptr, rf);
        EXPECT_TRUE(std::isnan(rf->max()));
        this->expect_filter(rf, input(this->values()), std::vector<uint8_t>(nullable ? 10 : 9, 1));
        size_t version = rf->rf_version();
        aggregation.append(input({T{10}}));
        EXPECT_EQ(T{10}, rf->max());
        EXPECT_GT(rf->rf_version(), version);
        std::vector<uint8_t> expected{1, 1, 1, 1, 1, 0, 0, 0, 0};
        if (nullable) {
            expected.push_back(1);
        }
        this->expect_filter(rf, input(this->values()), expected);
    }
}

TYPED_TEST(TopNRuntimeFilterTest, AggregationBuildsMixedNaNHeap) {
    using T = typename TestFixture::T;
    for (bool asc : {false, true}) {
        for (bool nullable : {false, true}) {
            typename TestFixture::Aggregation aggregation(asc, 1, nullable);
            auto input = [&](const std::vector<T>& values) {
                return nullable ? this->nullable_column(values) : this->column(values);
            };
            aggregation.append(input({T{5}, this->nan(), T{10}}));
            auto* rf = aggregation.build();
            ASSERT_NE(nullptr, rf);
            std::vector<uint8_t> expected;
            if (asc) {
                EXPECT_EQ(T{5}, rf->max());
                expected = {1, 1, 1, 1, 0, 0, 0, 0, 0};
            } else {
                EXPECT_TRUE(std::isnan(rf->min()));
                expected = {0, 0, 0, 0, 0, 0, 0, 1, 1};
            }
            if (nullable) {
                expected.push_back(1);
            }
            this->expect_filter(rf, input(this->values()), expected);
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, AggregationLimitTwo) {
    using T = typename TestFixture::T;
    for (bool asc : {false, true}) {
        for (bool nullable : {false, true}) {
            typename TestFixture::Aggregation aggregation(asc, 2, nullable);
            auto input = [&](const std::vector<T>& values) {
                return nullable ? this->nullable_column(values) : this->column(values);
            };
            aggregation.append(input(asc ? std::vector<T>{this->nan(), -this->nan()} : std::vector<T>{T{10}, T{5}}));
            auto* rf = aggregation.build();
            ASSERT_NE(nullptr, rf);
            aggregation.append(input(asc ? std::vector<T>{T{10}, T{20}} : std::vector<T>{this->nan(), T{20}}));
            std::vector<uint8_t> expected;
            if (asc) {
                EXPECT_EQ(T{20}, rf->max());
                expected = {1, 1, 1, 1, 1, 1, 0, 0, 0};
            } else {
                EXPECT_EQ(T{20}, rf->min());
                expected = {0, 0, 0, 0, 0, 1, 1, 1, 1};
            }
            if (nullable) {
                expected.push_back(1);
            }
            this->expect_filter(rf, input(this->values()), expected);
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, AggregationUpdaterPreservesSelection) {
    using T = typename TestFixture::T;
    for (bool asc : {false, true}) {
        for (bool nullable : {false, true}) {
            typename TestFixture::Aggregation aggregation(asc, 1, nullable);
            auto input = [&](const std::vector<T>& values) {
                return nullable ? this->nullable_column(values) : this->column(values);
            };
            aggregation.append(input({asc ? this->nan() : T{10}}));
            auto* rf = aggregation.build();
            ASSERT_NE(nullptr, rf);
            auto next = input(asc ? std::vector<T>{T{5}, T{10}} : std::vector<T>{this->nan(), T{20}});
            Filter selection{0, 1};
            if (nullable) {
                selection.push_back(1);
            }
            aggregation.aggregator->topn_runtime_filter_builder()->update(Columns{next}, selection);
            if (asc) {
                EXPECT_EQ(T{10}, rf->max());
            } else {
                EXPECT_EQ(T{20}, rf->min());
            }
        }
    }
}

TYPED_TEST(TopNRuntimeFilterTest, AggregationNaNTiesKeepGroupCounts) {
    using T = typename TestFixture::T;
    for (bool filtering : {false, true}) {
        for (bool nullable : {false, true}) {
            typename TestFixture::Aggregation aggregation(false, 1, nullable);
            auto input = [&](const std::vector<T>& values) {
                return nullable ? this->nullable_column(values) : this->column(values);
            };
            aggregation.append(input({T{10}, T{5}}));
            auto* rf = aggregation.build();
            ASSERT_NE(nullptr, rf);
            AggDataPtr nan_state = nullptr;
            for (const auto& values :
                 {std::vector<T>{this->nan(), this->nan()}, std::vector<T>{this->nan(), -this->nan(), -this->nan()}}) {
                auto next = input(values);
                if (filtering) {
                    RuntimeFilter::RunningContext ctx;
                    ctx.use_merged_selection = false;
                    rf->evaluate(next.get(), &ctx);
                    next->as_mutable_raw_ptr()->filter(ctx.selection);
                }
                aggregation.append(next);
                ASSERT_GE(aggregation.states.size(), 2);
                if (nan_state == nullptr) {
                    nan_state = aggregation.states[0];
                    EXPECT_EQ(nan_state, aggregation.states[1]);
                } else {
                    EXPECT_EQ(nan_state, aggregation.states[0]);
                }
            }
            size_t nan_groups = 0;
            for (const auto& [value, count] : aggregation.groups()) {
                if (std::isnan(value)) {
                    ++nan_groups;
                    EXPECT_EQ(std::signbit(value) ? 2 : 3, count);
                }
            }
            EXPECT_EQ(2, nan_groups);
        }
    }
}

} // namespace
} // namespace starrocks
