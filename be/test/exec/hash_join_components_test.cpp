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

#include "exec/hash_join_components.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <list>
#include <map>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <vector>

#include "base/failpoint/fail_point.h"
#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "exec/hash_joiner.h"
#include "exec/join/join_hash_table.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

// An inner join on one INT key with a four-column build side, which the adaptive builder plans as 16 partitions.
class AdaptivePartitionHashJoinBuilderTest : public ::testing::Test {
protected:
    static constexpr int64_t kNumPartitions = 16;
    static constexpr int64_t kNumRows = 100;
    static constexpr int kNumBuildColumns = 4;
    static constexpr SlotId kProbeKeySlot = 0;
    static constexpr SlotId kBuildKeySlot = 1;

    void SetUp() override {
        TQueryOptions query_options;
        query_options.batch_size = 4096;
        _runtime_state = std::make_shared<RuntimeState>(TUniqueId(), query_options, TQueryGlobals(), nullptr);
        _runtime_state->init_instance_mem_tracker();

        TDescriptorTableBuilder desc_tbl_builder;
        TTupleDescriptorBuilder probe_tuple;
        probe_tuple.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("p0").column_pos(0).nullable(false).build());
        probe_tuple.build(&desc_tbl_builder);
        TTupleDescriptorBuilder build_tuple;
        for (int i = 0; i < kNumBuildColumns; ++i) {
            build_tuple.add_slot(TSlotDescriptorBuilder()
                                         .type(TYPE_INT)
                                         .column_name("b" + std::to_string(i))
                                         .column_pos(i)
                                         .nullable(false)
                                         .build());
        }
        build_tuple.build(&desc_tbl_builder);
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(_runtime_state.get(), &_pool, desc_tbl_builder.desc_tbl(), &desc_tbl,
                                        query_options.batch_size));
        RecordDescriptor probe_desc(*desc_tbl, std::vector<TTupleId>{0});
        RecordDescriptor build_desc(*desc_tbl, std::vector<TTupleId>{1});

        std::vector<TExpr> build_keys{ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(kBuildKeySlot, false)};
        std::vector<TExpr> probe_keys{ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(kProbeKeySlot, false)};
        std::vector<ExprContext*> build_expr_ctxs;
        std::vector<ExprContext*> probe_expr_ctxs;
        ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, _runtime_state.get(), &build_keys,
                                                                 &build_expr_ctxs));
        ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, _runtime_state.get(), &probe_keys,
                                                                 &probe_expr_ctxs));

        _hash_join_node.__set_join_op(TJoinOp::INNER_JOIN);
        _hash_join_node.__set_distribution_mode(TJoinDistributionMode::PARTITIONED);
        // HashJoiner keeps references into its param, so the param lives as long as the joiner.
        _joiner_param = std::make_unique<HashJoinerParam>(
                &_pool, _hash_join_node, std::vector<bool>{false}, build_expr_ctxs, probe_expr_ctxs,
                std::vector<ExprContext*>{}, std::vector<ExprContext*>{}, build_desc, probe_desc,
                TPlanNodeType::OLAP_SCAN_NODE, TPlanNodeType::OLAP_SCAN_NODE, true,
                std::list<RuntimeFilterBuildDescriptor*>{}, std::set<SlotId>{}, std::set<SlotId>{}, 1,
                TJoinDistributionMode::PARTITIONED, false, true, false, std::map<SlotId, ExprContext*>{},
                TExprOpcode::INVALID_OPCODE, nullptr, nullptr);
        _joiner = std::make_unique<HashJoiner>(*_joiner_param);
    }

    void TearDown() override { set_always_use_partition_join(false); }

    static void set_always_use_partition_join(bool enable) {
        auto* fp = failpoint::FailPointRegistry::GetInstance()->get("always_use_partition_join");
        ASSERT_NE(nullptr, fp);
        PFailPointTriggerMode mode;
        mode.set_mode(enable ? FailPointTriggerModeType::ENABLE : FailPointTriggerModeType::DISABLE);
        fp->setMode(mode);
    }

    void prepare_builder() { ASSERT_OK(_joiner->prepare_builder(_runtime_state.get(), &_profile)); }

    HashJoinBuilder* builder() { return _joiner->hash_join_builder(); }

    int64_t partition_nums() { return _joiner->build_metrics().partition_nums->value(); }

    // visitHt() creates every hash table that does not exist yet.
    int64_t num_builders() {
        int64_t num_builders = 0;
        builder()->visitHt([&num_builders](JoinHashTable*) { ++num_builders; });
        return num_builders;
    }

    int64_t num_hash_table_rows() {
        int64_t num_rows = 0;
        builder()->visitHt([&num_rows](JoinHashTable* ht) { num_rows += ht->get_row_count(); });
        return num_rows;
    }

    Status append_build_rows(int32_t first_key, int64_t num_rows = kNumRows) {
        std::vector<int32_t> values(num_rows);
        std::iota(values.begin(), values.end(), first_key);
        auto chunk = std::make_shared<Chunk>();
        for (int i = 0; i < kNumBuildColumns; ++i) {
            chunk->append_column(ColumnTestHelper::build_column<int32_t>(values), kBuildKeySlot + i);
        }
        return builder()->append_chunk(_runtime_state.get(), chunk);
    }

    std::shared_ptr<RuntimeState> _runtime_state;
    ObjectPool _pool;
    RuntimeProfile _profile{"AdaptivePartitionHashJoinBuilderTest"};
    THashJoinNode _hash_join_node;
    std::unique_ptr<HashJoinerParam> _joiner_param;
    std::unique_ptr<HashJoiner> _joiner;
};

TEST_F(AdaptivePartitionHashJoinBuilderTest, small_build_side_creates_one_hash_table) {
    prepare_builder();
    ASSERT_EQ(kNumPartitions, partition_nums());
    // prepare_builder() reads the output column counts from the first partition, which creates its hash table.
    const int64_t empty_table_bytes = builder()->ht_mem_usage();
    ASSERT_GT(empty_table_bytes, 0);

    ASSERT_OK(append_build_rows(0));
    ASSERT_EQ(empty_table_bytes, builder()->ht_mem_usage());

    ASSERT_OK(builder()->build(_runtime_state.get()));
    ASSERT_EQ(1, partition_nums());
    ASSERT_EQ(1, num_builders());
    ASSERT_EQ(kNumRows, num_hash_table_rows());
}

TEST_F(AdaptivePartitionHashJoinBuilderTest, partitioned_build_side_creates_hash_tables_on_use) {
    // The failpoint leaves the buffering thresholds at zero, so the first chunk ends buffering.
    set_always_use_partition_join(true);
    prepare_builder();
    const int64_t empty_table_bytes = builder()->ht_mem_usage();

    ASSERT_OK(append_build_rows(0));
    ASSERT_EQ(empty_table_bytes, builder()->ht_mem_usage());

    ASSERT_OK(builder()->build(_runtime_state.get()));
    ASSERT_EQ(kNumPartitions, partition_nums());
    ASSERT_EQ(kNumPartitions, num_builders());
    ASSERT_EQ(kNumRows, num_hash_table_rows());
}

TEST_F(AdaptivePartitionHashJoinBuilderTest, reset_after_spill_start_drops_every_hash_table) {
    prepare_builder();
    ASSERT_OK(append_build_rows(0));
    ASSERT_OK(builder()->prepare_for_spill_start(_runtime_state.get()));
    ASSERT_EQ(kNumPartitions, num_builders());
    ASSERT_EQ(kNumRows, num_hash_table_rows());

    builder()->reset(_joiner->hash_table_param());
    ASSERT_EQ(0, builder()->ht_mem_usage());
    ASSERT_EQ(kNumPartitions, partition_nums());

    ASSERT_OK(append_build_rows(static_cast<int32_t>(kNumRows)));
    ASSERT_OK(builder()->build(_runtime_state.get()));
    ASSERT_EQ(1, partition_nums());
    ASSERT_EQ(1, num_builders());
    ASSERT_EQ(kNumRows, num_hash_table_rows());
}

TEST_F(AdaptivePartitionHashJoinBuilderTest, partitions_are_merged_into_a_table_of_exact_size) {
    set_always_use_partition_join(true);
    prepare_builder();
    for (int i = 0; i < 100; ++i) {
        ASSERT_OK(append_build_rows(i * 4096, 4096));
    }
    ASSERT_EQ(kNumPartitions, num_builders());
    // Without the failpoint the thresholds, which are zero, ask for one hash table.
    set_always_use_partition_join(false);
    ASSERT_OK(builder()->build(_runtime_state.get()));
    ASSERT_EQ(1, partition_nums());
    ASSERT_EQ(100 * 4096, num_hash_table_rows());
    builder()->visitHt([](JoinHashTable* ht) {
        const auto& build_chunk = ht->get_build_chunk();
        ASSERT_EQ(build_chunk->bytes_usage(), build_chunk->container_memory_usage());
        // Every row arrived, behind the dummy row.
        std::vector<int32_t> keys;
        for (size_t i = 1; i < build_chunk->num_rows(); ++i) {
            keys.emplace_back(build_chunk->columns()[0]->get(i).get_int32());
        }
        std::sort(keys.begin(), keys.end());
        std::vector<int32_t> expected_keys(100 * 4096);
        std::iota(expected_keys.begin(), expected_keys.end(), 0);
        ASSERT_EQ(expected_keys, keys);
    });
}

TEST_F(AdaptivePartitionHashJoinBuilderTest, build_info_without_build_creates_missing_hash_tables) {
    prepare_builder();
    const int64_t empty_table_bytes = builder()->ht_mem_usage();
    builder()->reset(_joiner->hash_table_param());
    ASSERT_EQ(0, builder()->ht_mem_usage());

    // A spilled builder never reaches build(), yet output_amplification_factor() still reads its build info.
    size_t bucket_size = 1;
    float avg_keys_per_bucket = 1;
    std::string hash_map_type;
    builder()->get_build_info(&bucket_size, &avg_keys_per_bucket, &hash_map_type);
    ASSERT_EQ(size_t{0}, bucket_size);
    ASSERT_EQ(kNumPartitions * empty_table_bytes, builder()->ht_mem_usage());
    ASSERT_EQ(kNumPartitions, num_builders());
}

} // namespace starrocks
