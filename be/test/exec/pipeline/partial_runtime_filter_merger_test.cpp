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

#include "base/testutil/assert.h"
#include "column/fixed_length_column.h"
#include "exec/pipeline/runtime_filter_types.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks::pipeline {

namespace {

constexpr size_t kLocalRfLimit = 100;
constexpr size_t kGlobalRfLimit = 1 << 20;
constexpr int kFuncVersion = TFunctionVersion::RUNTIME_FILTER_SERIALIZE_VERSION_3;

TRuntimeFilterDescription make_build_desc(
        bool has_remote_targets, TRuntimeFilterBuildJoinMode::type join_mode = TRuntimeFilterBuildJoinMode::BROADCAST,
        bool multi_partitioned = false, int num_instances = 1, bool build_size_uncertain = false) {
    TRuntimeFilterLayout layout;
    layout.__set_filter_id(1);
    layout.__set_local_layout(TRuntimeFilterLayoutMode::SINGLETON);
    layout.__set_global_layout(TRuntimeFilterLayoutMode::SINGLETON);
    layout.__set_pipeline_level_multi_partitioned(multi_partitioned);
    layout.__set_num_instances(num_instances);
    layout.__set_num_drivers_per_instance(1);

    TRuntimeFilterDescription desc;
    desc.__set_filter_id(1);
    desc.__set_expr_order(0);
    desc.__set_has_remote_targets(has_remote_targets);
    desc.__set_build_join_mode(join_mode);
    desc.__set_filter_type(TRuntimeFilterBuildType::JOIN_FILTER);
    desc.__set_build_expr(ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(1, false));
    desc.__set_layout(layout);
    desc.__set_build_size_uncertain(build_size_uncertain);
    desc.__set_plan_node_id_to_target_expr({{2, ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(3, false)}});
    return desc;
}

// A hash table key column: the dummy row at kHashJoinKeyColumnOffset followed by `num_rows` keys `i * step`.
ColumnPtr make_key_column(size_t num_rows, int32_t step) {
    auto column = Int32Column::create();
    column->append(0);
    for (size_t i = 1; i <= num_rows; ++i) {
        column->append(static_cast<int32_t>(i) * step);
    }
    return column;
}

} // namespace

class PartialRuntimeFilterMergerTest : public ::testing::Test {
protected:
    // Merges a single broadcast build of `num_rows` keys spaced by `step`, and returns the merged filter.
    RuntimeFilter* merge(bool has_remote_targets, size_t num_rows, int32_t step) {
        auto* desc = _pool.add(new RuntimeFilterBuildDescriptor());
        EXPECT_OK(desc->init(&_pool, make_build_desc(has_remote_targets), &_runtime_state));
        Columns columns{make_key_column(num_rows, step)};
        OpTRuntimeBloomFilterBuildParams params;
        params.emplace_back(
                RuntimeMembershipFilterBuildParam(false, false, false, std::move(columns), nullptr, TYPE_INT_DESC));

        PartialRuntimeFilterMerger merger(&_pool, kLocalRfLimit, kGlobalRfLimit, kFuncVersion, true);
        merger.incr_builder();
        auto merged = merger.add_partial_filters(0, num_rows, {}, std::move(params), {desc});
        EXPECT_TRUE(merged.ok());
        EXPECT_TRUE(merged.value());
        return desc->runtime_filter();
    }

    RuntimeFilterBuildDescriptor* make_desc(
            TRuntimeFilterBuildJoinMode::type join_mode = TRuntimeFilterBuildJoinMode::BROADCAST,
            bool multi_partitioned = false, bool has_remote_targets = false) {
        auto* desc = _pool.add(new RuntimeFilterBuildDescriptor());
        EXPECT_OK(
                desc->init(&_pool, make_build_desc(has_remote_targets, join_mode, multi_partitioned), &_runtime_state));
        return desc;
    }

    ObjectPool _pool;
    RuntimeState _runtime_state;
};

// The local row limit bounds the bloom filter; a bitset filter over a small key range is built beyond it.
TEST_F(PartialRuntimeFilterMergerTest, LocalFilterOverRowLimitUsesBitset) {
    auto* rf = merge(false, 1000, 1);
    ASSERT_NE(nullptr, rf);
    ASSERT_EQ(RuntimeFilterSerializeType::BITSET_FILTER, rf->type());
}

TEST_F(PartialRuntimeFilterMergerTest, LocalFilterOverRowLimitWithWideKeyRangeIsSkipped) {
    auto* rf = merge(false, 1000, 1000000);
    ASSERT_EQ(nullptr, rf);
}

TEST_F(PartialRuntimeFilterMergerTest, LocalFilterWithinRowLimitWithWideKeyRangeUsesBloom) {
    auto* rf = merge(false, kLocalRfLimit, 1000000);
    ASSERT_NE(nullptr, rf);
    ASSERT_EQ(RuntimeFilterSerializeType::BLOOM_FILTER, rf->type());
}

TEST_F(PartialRuntimeFilterMergerTest, RemoteFilterOverLocalRowLimitIsUnchanged) {
    auto* bitset = merge(true, 1000, 1);
    ASSERT_NE(nullptr, bitset);
    ASSERT_EQ(RuntimeFilterSerializeType::BITSET_FILTER, bitset->type());

    auto* bloom = merge(true, 1000, 1000000);
    ASSERT_NE(nullptr, bloom);
    ASSERT_EQ(RuntimeFilterSerializeType::BLOOM_FILTER, bloom->type());
}

// HashJoiner keeps the build columns of a local filter over the row limit only when it will be a bitset filter.
TEST_F(PartialRuntimeFilterMergerTest, CanBuildLocalBitsetFilter) {
    const Columns narrow{make_key_column(1000, 1)};
    const Columns wide{make_key_column(1000, 1000000)};
    auto* broadcast = make_desc();
    ASSERT_TRUE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(true, kFuncVersion, false, broadcast, narrow,
                                                                          1000, kGlobalRfLimit));
    // the key range makes a bitset larger than a bloom filter
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(true, kFuncVersion, false, broadcast, wide,
                                                                           1000, kGlobalRfLimit));
    // bitset filters disabled, or a version that can not serialize them
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(false, kFuncVersion, false, broadcast,
                                                                           narrow, 1000, kGlobalRfLimit));
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(
            true, TFunctionVersion::RUNTIME_FILTER_SERIALIZE_VERSION_2, false, broadcast, narrow, 1000,
            kGlobalRfLimit));
    // more build rows than the global limit: the merger does not build a bitset filter either
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(true, kFuncVersion, false, broadcast, narrow,
                                                                           1000, 999));
    // only a broadcast join that is not skew builds a bitset filter
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(true, kFuncVersion, true, broadcast, narrow,
                                                                           1000, kGlobalRfLimit));
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(
            true, kFuncVersion, false, make_desc(TRuntimeFilterBuildJoinMode::PARTITIONED), narrow, 1000,
            kGlobalRfLimit));
    // multi-partitioned and colocate filters are merged as bloom filters
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(
            true, kFuncVersion, false, make_desc(TRuntimeFilterBuildJoinMode::BROADCAST, true), narrow, 1000,
            kGlobalRfLimit));
    auto* colocate = make_desc();
    colocate->set_num_colocate_partition(2);
    ASSERT_FALSE(PartialRuntimeFilterMerger::can_build_local_bitset_filter(true, kFuncVersion, false, colocate, narrow,
                                                                           1000, kGlobalRfLimit));
}

// HashJoiner drops the build columns of a local filter over the row limit unless it will be a bitset filter.
TEST_F(PartialRuntimeFilterMergerTest, SkipsLocalFilterOverLimit) {
    const Columns narrow{make_key_column(1000, 1)};
    const Columns wide{make_key_column(1000, 1000000)};
    auto* local = make_desc();
    auto* remote = make_desc(TRuntimeFilterBuildJoinMode::BROADCAST, false, true);
    // within the limit, or remote: never skipped by the local limit
    ASSERT_FALSE(PartialRuntimeFilterMerger::skips_local_filter_over_limit(true, kFuncVersion, false, local, wide, 1000,
                                                                           kLocalRfLimit * 10, kGlobalRfLimit));
    ASSERT_FALSE(PartialRuntimeFilterMerger::skips_local_filter_over_limit(true, kFuncVersion, false, remote, wide,
                                                                           1000, kLocalRfLimit, kGlobalRfLimit));
    // over the limit: kept only as a bitset filter
    ASSERT_FALSE(PartialRuntimeFilterMerger::skips_local_filter_over_limit(true, kFuncVersion, false, local, narrow,
                                                                           1000, kLocalRfLimit, kGlobalRfLimit));
    ASSERT_TRUE(PartialRuntimeFilterMerger::skips_local_filter_over_limit(true, kFuncVersion, false, local, wide, 1000,
                                                                          kLocalRfLimit, kGlobalRfLimit));
    ASSERT_TRUE(PartialRuntimeFilterMerger::skips_local_filter_over_limit(false, kFuncVersion, false, local, narrow,
                                                                          1000, kLocalRfLimit, kGlobalRfLimit));
}

// A multi-partitioned remote filter whose instance build exceeds the global limit is degraded to min/max only; the
// per-driver bloom filters must be degraded the same way before they are concatenated into it, keeping NULL.
TEST_F(PartialRuntimeFilterMergerTest, MultiPartitionedRemoteFilterOverGlobalLimitMergesMinMax) {
    constexpr size_t kSmallGlobalRfLimit = 100;
    auto* desc = make_desc(TRuntimeFilterBuildJoinMode::PARTITIONED, true, true);

    std::vector<std::shared_ptr<ComposedRuntimeBloomFilter<TYPE_INT>>> partial_filters;
    auto make_params = [&partial_filters](int32_t lo, int32_t hi, bool has_null) {
        auto rf = std::make_shared<ComposedRuntimeBloomFilter<TYPE_INT>>();
        rf->membership_filter().init(hi - lo + 1);
        for (int32_t v = lo; v <= hi; ++v) {
            rf->insert(v);
        }
        if (has_null) {
            rf->insert_null();
        }
        partial_filters.push_back(rf);
        OpTRuntimeBloomFilterBuildParams params;
        params.emplace_back(
                RuntimeMembershipFilterBuildParam(true, false, false, {}, std::move(rf), TypeDescriptor(TYPE_INT)));
        return params;
    };

    PartialRuntimeFilterMerger merger(&_pool, kLocalRfLimit, kSmallGlobalRfLimit, kFuncVersion, true);
    merger.incr_builder();
    merger.incr_builder();
    auto first = merger.add_partial_filters(0, 60, {}, make_params(1, 60, false), {desc});
    ASSERT_TRUE(first.ok());
    ASSERT_FALSE(first.value());
    auto second = merger.add_partial_filters(1, 41, {}, make_params(100, 140, true), {desc});
    ASSERT_TRUE(second.ok());
    ASSERT_TRUE(second.value());

    auto* rf = desc->runtime_filter();
    ASSERT_NE(nullptr, rf);
    ASSERT_EQ(RuntimeFilterSerializeType::EMPTY_FILTER, rf->type());
    const auto* min_max = down_cast<const MinMaxRuntimeFilter<TYPE_INT>*>(rf->get_min_max_filter());
    ASSERT_EQ(1, min_max->min());
    ASSERT_EQ(140, min_max->max());
    // a NULL build key of a null-safe join must survive the degradation: the min/max filter checks NULL.
    ASSERT_TRUE(min_max->has_null());
    // the discarded per-driver bloom buffers are freed, also when a local filter over the limit is skipped.
    auto* local_desc = make_desc(TRuntimeFilterBuildJoinMode::PARTITIONED, true, false);
    PartialRuntimeFilterMerger local_merger(&_pool, kSmallGlobalRfLimit, kSmallGlobalRfLimit, kFuncVersion, true);
    local_merger.incr_builder();
    ASSERT_TRUE(local_merger.add_partial_filters(0, 101, {}, make_params(1, 101, false), {local_desc}).ok());
    ASSERT_EQ(nullptr, local_desc->runtime_filter());
    ASSERT_EQ(3, partial_filters.size());
    for (const auto& partial : partial_filters) {
        ASSERT_FALSE(partial->get_membership_filter()->can_use_bf());
    }
}

// When FE is not sure that the build fits the global limit, an instance keeps its bloom filter only within its even
// share of the limit. Otherwise only the limit itself applies, so a skewed instance keeps it.
TEST_F(PartialRuntimeFilterMergerTest, UncertainBuildSizeBoundsInstanceByItsShareOfGlobalLimit) {
    constexpr size_t kSmallGlobalRfLimit = 1000;
    constexpr int kNumInstances = 4;
    auto merge_shuffle = [&](size_t num_rows, bool build_size_uncertain, bool has_remote_targets = true) {
        auto* desc = _pool.add(new RuntimeFilterBuildDescriptor());
        EXPECT_OK(desc->init(&_pool,
                             make_build_desc(has_remote_targets, TRuntimeFilterBuildJoinMode::PARTITIONED, false,
                                             kNumInstances, build_size_uncertain),
                             &_runtime_state));
        OpTRuntimeBloomFilterBuildParams params;
        params.emplace_back(RuntimeMembershipFilterBuildParam(false, false, false, {make_key_column(num_rows, 1)},
                                                              nullptr, TYPE_INT_DESC));
        PartialRuntimeFilterMerger merger(&_pool, kSmallGlobalRfLimit, kSmallGlobalRfLimit, kFuncVersion, true);
        merger.incr_builder();
        EXPECT_TRUE(merger.add_partial_filters(0, num_rows, {}, std::move(params), {desc}).ok());
        return desc->runtime_filter();
    };

    auto* within_share = merge_shuffle(250, true);
    ASSERT_NE(nullptr, within_share);
    ASSERT_EQ(RuntimeFilterSerializeType::BLOOM_FILTER, within_share->type());

    auto* over_share = merge_shuffle(251, true);
    ASSERT_NE(nullptr, over_share);
    ASSERT_EQ(RuntimeFilterSerializeType::EMPTY_FILTER, over_share->type());
    const auto* min_max = down_cast<const MinMaxRuntimeFilter<TYPE_INT>*>(over_share->get_min_max_filter());
    ASSERT_EQ(1, min_max->min());
    ASSERT_EQ(251, min_max->max());

    auto* estimated_within_limit = merge_shuffle(1000, false);
    ASSERT_NE(nullptr, estimated_within_limit);
    ASSERT_EQ(RuntimeFilterSerializeType::BLOOM_FILTER, estimated_within_limit->type());

    // a local filter, which has no use for min/max alone, is skipped.
    ASSERT_NE(nullptr, merge_shuffle(250, true, false));
    ASSERT_EQ(nullptr, merge_shuffle(251, true, false));
    ASSERT_NE(nullptr, merge_shuffle(251, false, false));
}

} // namespace starrocks::pipeline
