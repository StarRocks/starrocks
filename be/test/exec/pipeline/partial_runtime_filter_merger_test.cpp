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

#include <algorithm>
#include <optional>
#include <vector>

#include "base/testutil/assert.h"
#include "column/fixed_length_column.h"
#include "exec/pipeline/hashjoin/hash_joiner_fwd.h"
#include "exec/pipeline/runtime_filter_types.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_filter_builder.h"
#include "runtime/runtime_filter_factory.h"
#include "runtime/runtime_filter_layout.h"
#include "runtime/runtime_state.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks::pipeline {

namespace {

constexpr size_t kLocalRfLimit = 100;
constexpr size_t kGlobalRfLimit = 1 << 20;
constexpr int kFuncVersion = TFunctionVersion::RUNTIME_FILTER_SERIALIZE_VERSION_3;

TRuntimeFilterDescription make_build_desc(
        bool has_remote_targets, TRuntimeFilterBuildJoinMode::type join_mode = TRuntimeFilterBuildJoinMode::BROADCAST,
        bool multi_partitioned = false) {
    TRuntimeFilterLayout layout;
    layout.__set_filter_id(1);
    layout.__set_local_layout(TRuntimeFilterLayoutMode::SINGLETON);
    layout.__set_global_layout(TRuntimeFilterLayoutMode::SINGLETON);
    layout.__set_pipeline_level_multi_partitioned(multi_partitioned);
    layout.__set_num_instances(1);
    layout.__set_num_drivers_per_instance(1);

    TRuntimeFilterDescription desc;
    desc.__set_filter_id(1);
    desc.__set_expr_order(0);
    desc.__set_has_remote_targets(has_remote_targets);
    desc.__set_build_join_mode(join_mode);
    desc.__set_filter_type(TRuntimeFilterBuildType::JOIN_FILTER);
    desc.__set_build_expr(ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(1, false));
    desc.__set_layout(layout);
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

    // The params of one builder of a multi-partitioned filter: its own bloom filter over `num_rows` keys.
    OpTRuntimeBloomFilterBuildParams partitioned_params(size_t num_rows, bool is_empty = false) {
        return partitioned_params(make_key_column(num_rows, 1), is_empty);
    }

    // The params of one builder of a multi-partitioned filter over a hash table key column (dummy row first).
    OpTRuntimeBloomFilterBuildParams partitioned_params(ColumnPtr key_column, bool is_empty = false) {
        const size_t num_rows = key_column->size() - kHashJoinKeyColumnOffset;
        Columns columns{std::move(key_column)};
        MutableRuntimeFilterPtr filter(
                RuntimeFilterFactory::create_bloom_filter(nullptr, TYPE_INT, TRuntimeFilterBuildJoinMode::PARTITIONED));
        filter->get_membership_filter()->init(num_rows);
        EXPECT_OK(RuntimeFilterBuilder::fill(filter.get(), TYPE_INT, columns, kHashJoinKeyColumnOffset, false));
        OpTRuntimeBloomFilterBuildParams params;
        params.emplace_back(RuntimeMembershipFilterBuildParam(true, false, is_empty, std::move(columns),
                                                              std::move(filter), TYPE_INT_DESC));
        return params;
    }

    // Merges a multi-partitioned shuffle-join filter of `builders.size()` builders, where a builder without a value
    // leaves no params, and returns the merged filter.
    RuntimeFilter* merge_partitioned(std::vector<std::optional<OpTRuntimeBloomFilterBuildParams>> builders) {
        auto* desc = make_desc(TRuntimeFilterBuildJoinMode::PARTITIONED, true, true);
        PartialRuntimeFilterMerger merger(&_pool, kLocalRfLimit, kGlobalRfLimit, kFuncVersion, true);
        for (size_t i = 0; i < builders.size(); ++i) {
            merger.incr_builder();
        }
        for (size_t i = 0; i < builders.size(); ++i) {
            auto params = builders[i].has_value() ? std::move(builders[i].value()) : OpTRuntimeBloomFilterBuildParams{};
            auto merged =
                    merger.add_partial_filters(i, builders[i].has_value() ? 10 : 0, {}, std::move(params), {desc});
            EXPECT_TRUE(merged.ok());
            EXPECT_EQ(i + 1 == builders.size(), merged.value());
        }
        return desc->runtime_filter();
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

// A multi-partitioned filter has one partition per builder, in builder order.
TEST_F(PartialRuntimeFilterMergerTest, PartitionedFilterHasOnePartitionPerBuilder) {
    std::vector<std::optional<OpTRuntimeBloomFilterBuildParams>> builders;
    for (int i = 0; i < 3; ++i) {
        builders.emplace_back(partitioned_params(10));
    }
    auto* rf = merge_partitioned(std::move(builders));
    ASSERT_NE(nullptr, rf);
    ASSERT_EQ(3u, rf->num_hash_partitions());
    ASSERT_FALSE(rf->is_pass_all());
}

// A builder that left no params (finished before it built its hash table) would shift the partitions of the
// builders after it, so the probes would look up rows in the wrong partition and drop them (#87963).
TEST_F(PartialRuntimeFilterMergerTest, PartitionedFilterWithBuilderWithoutParamsPassesAll) {
    std::vector<std::optional<OpTRuntimeBloomFilterBuildParams>> builders;
    builders.emplace_back(partitioned_params(10));
    builders.emplace_back(std::nullopt);
    builders.emplace_back(partitioned_params(10));
    auto* rf = merge_partitioned(std::move(builders));
    ASSERT_NE(nullptr, rf);
    ASSERT_EQ(0u, rf->num_hash_partitions());
    ASSERT_TRUE(rf->is_pass_all());
}

TEST_F(PartialRuntimeFilterMergerTest, PartitionedFilterWithEmptyParamsPassesAll) {
    std::vector<std::optional<OpTRuntimeBloomFilterBuildParams>> builders;
    builders.emplace_back(partitioned_params(10));
    builders.emplace_back(partitioned_params(10, true));
    auto* rf = merge_partitioned(std::move(builders));
    ASSERT_NE(nullptr, rf);
    ASSERT_EQ(0u, rf->num_hash_partitions());
    ASSERT_TRUE(rf->is_pass_all());
}

// The probe side of a multi-partitioned filter of 3 drivers: a row is looked up in the partition at the position of
// its driver. A filter that is missing the partition of driver 0 (what the merge built before) shifts the others,
// so it drops keys of driver 1 that the build side has. The merge now gives a filter that passes them.
TEST_F(PartialRuntimeFilterMergerTest, PartitionedFilterMissingAPartitionDropsBuildKeys) {
    constexpr int kNumDrivers = 3;
    TRuntimeFilterLayout t_layout;
    t_layout.__set_filter_id(1);
    t_layout.__set_local_layout(TRuntimeFilterLayoutMode::PIPELINE_SHUFFLE);
    t_layout.__set_global_layout(TRuntimeFilterLayoutMode::GLOBAL_SHUFFLE_2L);
    t_layout.__set_pipeline_level_multi_partitioned(true);
    t_layout.__set_num_instances(1);
    t_layout.__set_num_drivers_per_instance(kNumDrivers);
    RuntimeFilterLayout layout;
    layout.init(t_layout);

    // Keys looked up in the filter, and the number of rows of it that pass.
    auto count_passed = [&layout](const RuntimeFilter* rf, const ColumnPtr& keys) {
        RuntimeFilter::RunningContext ctx;
        if (rf->num_hash_partitions() > 0) {
            rf->compute_partition_index(layout, {keys.get()}, &ctx);
        }
        rf->evaluate(keys.get(), &ctx);
        return std::count_if(ctx.selection.begin(), ctx.selection.end(), [](uint8_t v) { return v != 0; });
    };

    // Route keys 1..300 to drivers as the probe side does, and give each driver the keys routed to it.
    auto all_keys = Int32Column::create();
    for (int32_t k = 1; k <= 300; ++k) {
        all_keys->append(k);
    }
    auto* router =
            RuntimeFilterFactory::create_bloom_filter(&_pool, TYPE_INT, TRuntimeFilterBuildJoinMode::PARTITIONED);
    RuntimeFilter::RunningContext route_ctx;
    router->compute_partition_index(layout, {all_keys.get()}, &route_ctx);
    std::vector<std::vector<int32_t>> driver_keys(kNumDrivers);
    for (size_t i = 0; i < all_keys->size(); ++i) {
        ASSERT_LT(route_ctx.hash_values[i], static_cast<uint32_t>(kNumDrivers));
        driver_keys[route_ctx.hash_values[i]].push_back(all_keys->immutable_data()[i]);
    }
    for (const auto& keys : driver_keys) {
        ASSERT_FALSE(keys.empty());
    }
    auto hash_table_keys = [&driver_keys](int driver) {
        auto column = Int32Column::create();
        column->append(0);
        for (int32_t k : driver_keys[driver]) {
            column->append(k);
        }
        return ColumnPtr(std::move(column));
    };
    auto driver_filter = [&](int driver) { return partitioned_params(hash_table_keys(driver))[0]->runtime_filter; };
    auto concat_drivers = [&](const std::vector<int>& drivers) {
        auto* rf =
                RuntimeFilterFactory::create_bloom_filter(&_pool, TYPE_INT, TRuntimeFilterBuildJoinMode::PARTITIONED);
        rf->get_membership_filter()->init(all_keys->size());
        for (int driver : drivers) {
            rf->concat(driver_filter(driver).get());
        }
        return rf;
    };

    auto probe_keys = Int32Column::create();
    for (int32_t k : driver_keys[1]) {
        probe_keys->append(k);
    }
    const ColumnPtr probe = std::move(probe_keys);
    const auto num_probe_keys = static_cast<std::ptrdiff_t>(probe->size());

    // all 3 partitions: every key of driver 1 passes
    ASSERT_EQ(num_probe_keys, count_passed(concat_drivers({0, 1, 2}), probe));
    // partition of driver 0 missing: keys of driver 1 are looked up in the partition of driver 2
    ASSERT_LT(count_passed(concat_drivers({1, 2}), probe), num_probe_keys);

    // the merge with builder 0 missing
    std::vector<std::optional<OpTRuntimeBloomFilterBuildParams>> builders;
    builders.emplace_back(std::nullopt);
    builders.emplace_back(partitioned_params(hash_table_keys(1)));
    builders.emplace_back(partitioned_params(hash_table_keys(2)));
    auto* merged = merge_partitioned(std::move(builders));
    ASSERT_NE(nullptr, merged);
    ASSERT_EQ(num_probe_keys, count_passed(merged, probe));
}

} // namespace starrocks::pipeline
