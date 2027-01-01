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

#include "storage/lake/compaction_policy.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <ctime>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "common/config_compaction_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "exec/exec_env.h"
#include "fs/fs_util.h"
#include "storage/lake/join_path.h"
#include "storage/lake/primary_key_compaction_policy.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_manager.h"
#include "storage/tablet_schema.h"
#include "test_util.h"

namespace starrocks::lake {

class LakeCompactionPolicyTest : public TestBase {
public:
    LakeCompactionPolicyTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_compaction_policy";

    void SetUp() override {
        // The whole BE test binary runs in one process, so snapshot every global config this fixture
        // (or its test bodies) overrides and restore it in TearDown. Leaked values change how later
        // suites pick compaction inputs -- max_cumulative_compaction_num_singleton_deltas=10 caps
        // SizeTieredCompactionPolicy::pick_rowsets() at 10 segments instead of the default 500.
        _saved_tablet_max_versions = config::tablet_max_versions;
        _saved_min_cumulative_deltas = config::min_cumulative_compaction_num_singleton_deltas;
        _saved_max_cumulative_deltas = config::max_cumulative_compaction_num_singleton_deltas;
        _saved_min_base_deltas = config::min_base_compaction_num_singleton_deltas;
        _saved_size_tiered_min_level_size = config::size_tiered_min_level_size;
        _saved_size_tiered_level_multiple = config::size_tiered_level_multiple;
        _saved_size_tiered_level_num = config::size_tiered_level_num;
        _saved_enable_size_tiered = config::enable_size_tiered_compaction_strategy;
        _saved_base_interval = config::base_compaction_interval_seconds_since_last_operation;

        config::tablet_max_versions = 1000;
        config::min_cumulative_compaction_num_singleton_deltas = 3;
        config::max_cumulative_compaction_num_singleton_deltas = 10;
        config::min_base_compaction_num_singleton_deltas = 5;
        config::size_tiered_min_level_size = 131072;
        config::size_tiered_level_multiple = 5;
        config::size_tiered_level_num = 7;

        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        config::tablet_max_versions = _saved_tablet_max_versions;
        config::min_cumulative_compaction_num_singleton_deltas = _saved_min_cumulative_deltas;
        config::max_cumulative_compaction_num_singleton_deltas = _saved_max_cumulative_deltas;
        config::min_base_compaction_num_singleton_deltas = _saved_min_base_deltas;
        config::size_tiered_min_level_size = _saved_size_tiered_min_level_size;
        config::size_tiered_level_multiple = _saved_size_tiered_level_multiple;
        config::size_tiered_level_num = _saved_size_tiered_level_num;
        config::enable_size_tiered_compaction_strategy = _saved_enable_size_tiered;
        config::base_compaction_interval_seconds_since_last_operation = _saved_base_interval;

        remove_test_dir_ignore_error();
    }

    void add_data_rowset(uint32 id, bool overlap, int64_t level) {
        auto* rowset_metadata = _tablet_metadata->mutable_rowsets()->Add();
        rowset_metadata->add_segment_metas()->set_filename("file1");
        rowset_metadata->add_segment_metas()->set_filename("file2");
        rowset_metadata->set_overlapped(overlap);
        rowset_metadata->set_num_rows(1);
        rowset_metadata->set_data_size(config::size_tiered_min_level_size *
                                       pow(config::size_tiered_level_multiple, level - 1) / 2);
        rowset_metadata->set_id(id);
        std::cout << "data rowset: " << id << ", data size: " << rowset_metadata->data_size() << std::endl;
    }

    void add_delete_rowset(uint32 id) {
        auto* rowset_metadata = _tablet_metadata->mutable_rowsets()->Add();
        rowset_metadata->set_overlapped(false);
        rowset_metadata->set_num_rows(0);
        rowset_metadata->set_data_size(0);
        rowset_metadata->set_id(id);
        auto* delete_predicate = rowset_metadata->mutable_delete_predicate();
        delete_predicate->set_version(-1);
        auto* binary_predicate = delete_predicate->add_binary_predicates();
        binary_predicate->set_column_name("c0");
        binary_predicate->set_op("<");
        binary_predicate->set_value("4");
        std::cout << "delete rowset: " << id << std::endl;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;

    // Config values captured in SetUp and put back in TearDown.
    int16_t _saved_tablet_max_versions = 0;
    int64_t _saved_min_cumulative_deltas = 0;
    int64_t _saved_max_cumulative_deltas = 0;
    int64_t _saved_min_base_deltas = 0;
    int64_t _saved_size_tiered_min_level_size = 0;
    int64_t _saved_size_tiered_level_multiple = 0;
    int64_t _saved_size_tiered_level_num = 0;
    bool _saved_enable_size_tiered = false;
    int64_t _saved_base_interval = 0;
};

// ------ BaseAndCumulativeCompactionPolicy ------

// rowsets: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
// cumulative point: 3
// compaction input rowsets: [4, 5, 6, 7, 8, 9, 10]
TEST_F(LakeCompactionPolicyTest, test_cumulative_by_segment_num) {
    config::enable_size_tiered_compaction_strategy = false;

    _tablet_metadata->set_cumulative_point(3);
    _tablet_metadata->set_version(2);
    for (int i = 1; i < 11; ++i) {
        auto* rowset_metadata = _tablet_metadata->mutable_rowsets()->Add();
        rowset_metadata->add_segment_metas()->set_filename("file");
        if (i <= 3) {
            rowset_metadata->set_overlapped(false);
        } else {
            rowset_metadata->set_overlapped(true);
        }
        rowset_metadata->set_id(i);
    }
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(7, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [4, 5, 6, 7, 8, 9, 10]
    ASSERT_EQ(7, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 4, input_rowsets[i]->id());
    }
}

// rowsets: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
// cumulative point: 6
// compaction input rowsets: [1, 2, 3, 4, 5, 6]
TEST_F(LakeCompactionPolicyTest, test_base_by_segment_num) {
    config::enable_size_tiered_compaction_strategy = false;

    _tablet_metadata->set_cumulative_point(6);
    _tablet_metadata->set_version(2);
    for (int i = 1; i < 11; ++i) {
        auto* rowset_metadata = _tablet_metadata->mutable_rowsets()->Add();
        rowset_metadata->add_segment_metas()->set_filename("file");
        if (i <= 6) {
            rowset_metadata->set_overlapped(false);
        } else {
            rowset_metadata->set_overlapped(true);
        }
        rowset_metadata->set_id(i);
    }
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(6, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5, 6]
    ASSERT_EQ(6, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

TEST_F(LakeCompactionPolicyTest, test_base_respects_window_and_interval) {
    config::enable_size_tiered_compaction_strategy = false;
    config::base_compaction_interval_seconds_since_last_operation = 3600;
    _tablet_metadata->set_cumulative_point(6);
    for (int i = 1; i <= 10; ++i) {
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_id(i);
        rowset->add_segment_metas()->set_filename("file");
    }

    ASSIGN_OR_ABORT(auto forbidden, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false, false, false));
    ASSIGN_OR_ABORT(auto cumulative, forbidden->pick_rowsets());
    ASSERT_EQ(4, cumulative.size());
    EXPECT_EQ(7, cumulative.front()->id());
    EXPECT_FALSE(forbidden->picked_base_compaction());

    _tablet_metadata->set_last_base_compaction_time(time(nullptr));
    EXPECT_EQ(4, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(auto cooling, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto cooling_rowsets, cooling->pick_rowsets());
    ASSERT_EQ(4, cooling_rowsets.size());
    EXPECT_FALSE(cooling->picked_base_compaction());

    _tablet_metadata->set_last_base_compaction_time(time(nullptr) - 3601);
    ASSIGN_OR_ABORT(auto ready, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto base, ready->pick_rowsets());
    ASSERT_EQ(6, base.size());
    EXPECT_TRUE(ready->picked_base_compaction());

    _tablet_metadata->set_last_base_compaction_time(time(nullptr));
    ASSIGN_OR_ABORT(auto forced, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, true, false, false));
    ASSIGN_OR_ABORT(auto forced_rowsets, forced->pick_rowsets());
    ASSERT_EQ(6, forced_rowsets.size());
    EXPECT_TRUE(forced->picked_base_compaction());
}

// ------ SizeTieredCompactionPolicy ------

// 1 rowset with 2 overlap segments, below the 3 segments a level needs here
//
// rowsets:      [1]
// rowsets size: [327680]
// compaction input rowsets: []
TEST_F(LakeCompactionPolicyTest, test_size_tiered_min_compaction) {
    config::enable_size_tiered_compaction_strategy = true;

    add_data_rowset(1, true, 2);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // Nothing is picked, so the tablet reports no work.
    ASSERT_EQ(0, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: []
    ASSERT_TRUE(input_rowsets.empty());
}

// The score of a size-tiered tablet must be zero whenever an automatic compaction would pick nothing.
// Otherwise a lake_compaction_score_selector_min_score below the minimum segment count of a level lets FE
// schedule the tablet over and over, and each compaction commits a version with no input rowsets.
// With the default min_cumulative_compaction_num_singleton_deltas a level needs 5 segments.
//
// rowsets:      [1] with 3 overlapped segments, as written by one load that spills
//               then [1, 2, 3, 4], then [1, 2, 3, 4, 5]
// rowsets size: [393216], then 327680 each
TEST_F(LakeCompactionPolicyTest, test_size_tiered_score_matches_pick) {
    config::enable_size_tiered_compaction_strategy = true;
    config::min_cumulative_compaction_num_singleton_deltas = 5;

    auto check_score_and_pick = [&](double expected_score, size_t expected_input_rowsets) {
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        EXPECT_EQ(expected_score, compaction_score(_tablet_mgr.get(), _tablet_metadata));
        ASSIGN_OR_ABORT(auto policy, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata,
                                                              false /* force_base_compaction */));
        ASSIGN_OR_ABORT(auto input_rowsets, policy->pick_rowsets());
        EXPECT_EQ(expected_input_rowsets, input_rowsets.size());
    };

    auto* spilled = _tablet_metadata->mutable_rowsets()->Add();
    for (int i = 0; i < 3; ++i) {
        spilled->add_segment_metas()->set_filename("segment" + std::to_string(i));
    }
    spilled->set_overlapped(true);
    spilled->set_num_rows(3);
    spilled->set_data_size(3 * config::size_tiered_min_level_size);
    spilled->set_id(1);
    _tablet_metadata->set_version(2);
    check_score_and_pick(0, 0);

    // A manual compaction still merges the 3 segments.
    ASSIGN_OR_ABORT(auto manual,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, true /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto manual_rowsets, manual->pick_rowsets());
    ASSERT_EQ(1, manual_rowsets.size());
    EXPECT_EQ(1, manual_rowsets[0]->id());

    _tablet_metadata->clear_rowsets();
    for (uint32 id = 1; id <= 4; ++id) {
        add_data_rowset(id, false, 2);
    }
    _tablet_metadata->set_version(3);
    check_score_and_pick(0, 0);

    add_data_rowset(5, false, 2);
    _tablet_metadata->set_version(4);
    check_score_and_pick(5, 5);
}

// 6 rowsets in level 2
//
// rowsets:      [1, 2, 3, 4, 5, 6]
// rowsets size: [327680, 327680, 327680, 327680, 327680, 327680]
// compaction input rowsets: [1, 2, 3, 4, 5, 6]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_max_compaction) {
    config::enable_size_tiered_compaction_strategy = true;

    for (int i = 1; i < 7; ++i) {
        add_data_rowset(i, false, 2);
    }

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(6, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5, 6]
    ASSERT_EQ(6, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
    EXPECT_FALSE(compaction_policy->picked_base_compaction());

    _tablet_metadata->set_last_base_compaction_time(time(nullptr));
    config::base_compaction_interval_seconds_since_last_operation = 3600;
    EXPECT_EQ(6, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(auto cooling, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto cooling_rowsets, cooling->pick_rowsets());
    ASSERT_EQ(6, cooling_rowsets.size());
    EXPECT_EQ(1, cooling_rowsets.front()->id());
    EXPECT_FALSE(cooling->picked_base_compaction());

    _tablet_metadata->clear_last_base_compaction_time();
    ASSIGN_OR_ABORT(auto forbidden, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false, false, false));
    ASSIGN_OR_ABORT(auto forbidden_rowsets, forbidden->pick_rowsets());
    ASSERT_EQ(6, forbidden_rowsets.size());
    EXPECT_EQ(1, forbidden_rowsets.front()->id());
    EXPECT_FALSE(forbidden->picked_base_compaction());
}

TEST_F(LakeCompactionPolicyTest, test_size_tiered_delete_pressure_respects_base_restrictions) {
    config::enable_size_tiered_compaction_strategy = true;
    config::tablet_max_versions = 10;

    add_data_rowset(1, false, 4);
    add_delete_rowset(2);
    for (int i = 0; i < 4; ++i) {
        add_data_rowset(i + 3, false, 2);
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSIGN_OR_ABORT(auto allowed, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto base_rowsets, allowed->pick_rowsets());
    ASSERT_FALSE(base_rowsets.empty());
    EXPECT_EQ(1, base_rowsets.front()->id());
    EXPECT_TRUE(allowed->picked_base_compaction());

    ASSIGN_OR_ABORT(auto forbidden, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false, false, false));
    ASSIGN_OR_ABORT(auto cumulative_rowsets, forbidden->pick_rowsets());
    ASSERT_EQ(4, cumulative_rowsets.size());
    EXPECT_EQ(3, cumulative_rowsets.front()->id());
    EXPECT_FALSE(forbidden->picked_base_compaction());

    config::base_compaction_interval_seconds_since_last_operation = 3600;
    _tablet_metadata->set_last_base_compaction_time(time(nullptr));
    ASSIGN_OR_ABORT(auto cooling, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto cooling_rowsets, cooling->pick_rowsets());
    ASSERT_EQ(4, cooling_rowsets.size());
    EXPECT_EQ(3, cooling_rowsets.front()->id());
    EXPECT_FALSE(cooling->picked_base_compaction());

    ASSIGN_OR_ABORT(auto manual, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, true, false, false));
    ASSIGN_OR_ABORT(auto manual_rowsets, manual->pick_rowsets());
    ASSERT_FALSE(manual_rowsets.empty());
    EXPECT_EQ(1, manual_rowsets.front()->id());
    EXPECT_TRUE(manual->picked_base_compaction());
}

// 6 rowsets in level 2
// config::max_cumulative_compaction_num_singleton_deltas = 5
//
// rowsets:      [1, 2, 3, 4, 5, 6]
// rowsets size: [327680, 327680, 327680, 327680, 327680, 327680]
// compaction input rowsets: [1, 2, 3, 4, 5]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_max_compaction_by_max_singleton_deltas_config) {
    config::enable_size_tiered_compaction_strategy = true;
    config::max_cumulative_compaction_num_singleton_deltas = 5;

    for (int i = 1; i < 7; ++i) {
        add_data_rowset(i, false, 2);
    }

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(6, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5]
    ASSERT_EQ(5, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 2 data rowsets, 1 delete rowset middle
//
// rowsets:      [1, 2, 3]
// rowsets size: [327680, delete, 327680]
// compaction input rowsets: [1, 2, 3]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_one_delete_middle) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);
    add_data_rowset(id++, true, 2);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(4, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3]
    ASSERT_EQ(3, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 2 data rowsets, 2 delete rowsets middle
//
// rowsets:      [1, 2, 3, 4]
// rowsets size: [327680, delete, delete, 327680]
// compaction input rowsets: [1, 2, 3, 4]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_two_delete_middle) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);
    add_delete_rowset(id++);
    add_data_rowset(id++, true, 2);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(5, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4]
    ASSERT_EQ(4, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 2 delete rowsets first, 2 data rowsets
//
// rowsets:      [1, 2, 3, 4]
// rowsets size: [delete, delete, 327680, 327680]
// compaction input rowsets: [1, 2, 3, 4]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_two_delete_first) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_delete_rowset(id++);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, true, 2);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(5, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4]
    ASSERT_EQ(4, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 6 data rowsets, 1 delete rowset, config::tablet_max_versions = 10
//
// rowsets:      [1, 2, 3, 4, 5, 6, 7]
// rowsets size: [1638400, 1638400, 327680, 327680, 327680, 65536, delete]
// compaction input rowsets: [1, 2, 3, 4, 5, 6, 7]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_delete_limit_force_base_compaction) {
    config::enable_size_tiered_compaction_strategy = true;
    config::tablet_max_versions = 10;

    uint32 id = 1;
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 1);
    add_delete_rowset(id++);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(7, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5, 6, 7]
    ASSERT_EQ(7, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 3 rowsets, descending order level size
//
// rowsets:      [1, 2, 3]
// rowsets size: [8192000, 1638400, 327680]
// compaction input rowsets: []
TEST_F(LakeCompactionPolicyTest, test_size_tiered_descending_order_level_size) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 4);
    add_data_rowset(id++, true, 3);
    add_data_rowset(id++, true, 2);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // The selected level holds 2 segments, below the 3 a level needs here: nothing is picked and the score is 0.
    ASSERT_EQ(0, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: []
    ASSERT_TRUE(input_rowsets.empty());
}

// 8 rowsets, multi descending order level size
//
// rowsets:      [1, 2, 3, 4, 5, 6, 7, 8]
// rowsets size: [8192000, 1638400, 1638400, 1638400, 327680, 327680, 327680, 327680]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_multi_descending_order_level_size) {
    config::enable_size_tiered_compaction_strategy = true;

    // compaction version 2
    // rowsets: [1, 2, 3, 4, 5, 6, 7, 8]
    uint32 id = 1;
    add_data_rowset(id++, true, 4);
    add_data_rowset(id++, true, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, true, 3);
    add_data_rowset(id++, true, 2);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, true, 2);
    add_data_rowset(id++, true, 2);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(7, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));

    // compact 5 ~ 8
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [5, 6, 7, 8]
    ASSERT_EQ(4, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 5, input_rowsets[i]->id());
    }
    input_rowsets.clear();
    for (int i = 0; i < 4; i++) {
        _tablet_metadata->mutable_rowsets()->RemoveLast();
    }

    // compaction version 3
    // rowsets: [1, 2, 3, 4, 9]
    add_data_rowset(id++, false, 3);
    ASSERT_EQ(5, _tablet_metadata->rowsets_size());

    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(6, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));

    // compact 2 ~ 4, 9
    ASSIGN_OR_ABORT(input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [2, 3, 4, 9]
    ASSERT_EQ(4, input_rowsets.size());
    for (int i = 0, size = input_rowsets.size(); i < size; ++i) {
        if (i == size - 1) {
            EXPECT_EQ(9, input_rowsets[i]->id());
        } else {
            EXPECT_EQ(i + 2, input_rowsets[i]->id());
        }
    }
    input_rowsets.clear();
    for (int i = 0, size = 4; i < size; ++i) {
        _tablet_metadata->mutable_rowsets()->RemoveLast();
    }

    // compaction version 4
    // rowsets: [1, 10], rowset 1 is overlap
    add_data_rowset(id++, false, 4);
    ASSERT_EQ(2, _tablet_metadata->rowsets_size());

    _tablet_metadata->set_version(4);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(3, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));

    // compact 1, 10
    ASSIGN_OR_ABORT(input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 10]
    ASSERT_EQ(2, input_rowsets.size());
    EXPECT_EQ(1, input_rowsets[0]->id());
    EXPECT_EQ(10, input_rowsets[1]->id());
}

// 3 rowsets, order level size
//
// rowsets:      [1, 2, 3]
// rowsets size: [327680, 1638400, 8192000]
// compaction input rowsets: [1, 2, 3]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_order_level_size) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, true, 3);
    add_data_rowset(id++, true, 4);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(5, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3]
    ASSERT_EQ(3, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 2 data rowsets, 1 delete rowset at last
//
// rowsets:      [1, 2, 3]
// rowsets size: [1638400, 327680, delete]
// compaction input rowsets: [1, 2, 3]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_backtrace_base_compaction_delete_last) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(3, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3]
    ASSERT_EQ(3, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 6 data rowsets, 1 delete rowset at last
// 3 data rowsets in level 2
//
// rowsets:      [1, 2, 3, 4, 5, 6, 7]
// rowsets size: [1638400, 1638400, 327680, 327680, 327680, 65536, delete]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_backtrace_base_compaction_delete_last_2) {
    config::enable_size_tiered_compaction_strategy = true;

    // compaction version 2
    // rowsets: [1, 2, 3, 4, 5, 6, 7]
    uint32 id = 1;
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 1);
    add_delete_rowset(id++);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // Every level older than the delete rowset is folded into the base level, including the 3-segment
    // level [3, 4, 5]: it is not compacted on its own first anymore (see test_size_tiered_delete_fence).
    ASSERT_EQ(7, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5, 6, 7]
    ASSERT_EQ(7, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }

    // A second, independent layout: the delete rowset is still last, but the data in front of it is spread
    // over three levels ([1, 2], [8], [6]); the fold has to walk through all of them to reach rowset 0.
    // rowsets: [1, 2, 8, 6, 7]
    // release the Rowset objects of version 2 before the shared metadata is rewritten (Rowset::~Rowset checks
    // that its index is still inside the metadata it was created from)
    input_rowsets.clear();
    _tablet_metadata->clear_rowsets();
    add_data_rowset(1, false, 3);
    add_data_rowset(2, false, 3);
    add_data_rowset(8, false, 3);
    add_data_rowset(6, false, 1);
    add_delete_rowset(7);

    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(5, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));

    // compact 1, 2, 8, 6, 7
    ASSIGN_OR_ABORT(input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 8, 6, 7]
    ASSERT_EQ(5, input_rowsets.size());
    EXPECT_EQ(1, input_rowsets[0]->id());
    EXPECT_EQ(2, input_rowsets[1]->id());
    EXPECT_EQ(8, input_rowsets[2]->id());
    EXPECT_EQ(6, input_rowsets[3]->id());
    EXPECT_EQ(7, input_rowsets[4]->id());
}

// 4 data rowsets, multi delete rowset, 1 data rowset at last
//
// rowsets:      [1, 2, 3, 4, 5, 6]
// rowsets size: [1638400, 327680, delete, 65536, delete, 65536]
// compaction input rowsets: [1, 2, 3, 4, 5]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_backtrace_base_compaction_multi_delete_middle) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(5, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5]
    ASSERT_EQ(5, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// 3 data rowsets, continuous delete rowsets, 1 data rowset at last
//
// rowsets:      [1, 2, 3, 4, 5, 6]
// rowsets size: [1638400, 327680, delete, delete, delete, 65536]
// compaction input rowsets: [1, 2, 3, 4, 5]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_backtrace_base_compaction_continous_delete_middle) {
    config::enable_size_tiered_compaction_strategy = true;

    uint32 id = 1;
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);
    add_delete_rowset(id++);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSERT_EQ(5, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    // compaction input rowsets: [1, 2, 3, 4, 5]
    ASSERT_EQ(5, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// Delete fence: a level with [min_compaction_segment_num, FE min score) segments sits between the base level
// and a delete rowset. The FE never schedules it (too few segments) and the old fold rule never folded it
// (too many segments), so the delete rowset was left out of every level and everything older than the
// newest delete rowset was never compacted again.
//
// rowsets:      [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
// rowsets size: [8192000, 1638400, 1638400, 1638400, 327680, 327680, delete, 65536, 65536, delete, 65536, 65536]
// levels:       [1] [2, 3, 4] [5, 6] (7) [8, 9] (10) [11, 12]
// compaction input rowsets: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
TEST_F(LakeCompactionPolicyTest, test_size_tiered_delete_fence) {
    config::enable_size_tiered_compaction_strategy = true;
    // the fixture caps a compaction at 10 segments, which happens to equal the size of the base level
    // below; raise the cap so the assertions check the level chosen by the policy rather than the cap
    config::max_cumulative_compaction_num_singleton_deltas = 20;

    uint32 id = 1;
    add_data_rowset(id++, false, 4);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);
    add_data_rowset(id++, false, 1);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);
    add_data_rowset(id++, false, 1);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // base level [1 .. 10] = 8 data segments + 2 delete rowsets; [11, 12] is the newest level and is
    // small enough to be sealed on its own, so it stays outside the base level
    ASSERT_EQ(10, compaction_score(_tablet_mgr.get(), _tablet_metadata));

    ASSIGN_OR_ABORT(auto compaction_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto input_rowsets, compaction_policy->pick_rowsets());
    ASSERT_EQ(10, input_rowsets.size());
    for (int i = 0; i < input_rowsets.size(); ++i) {
        EXPECT_EQ(i + 1, input_rowsets[i]->id());
    }
}

// Same layout as test_size_tiered_delete_fence. Compacting the base level [1 .. 10] drops the delete rowsets by
// rewriting everything older than them, so it is a base compaction: it is not offered inside a forbidden time
// range or before the minimum base compaction interval has elapsed, and it counts for that interval when it runs.
TEST_F(LakeCompactionPolicyTest, test_size_tiered_delete_fold_respects_base_restrictions) {
    config::enable_size_tiered_compaction_strategy = true;
    config::max_cumulative_compaction_num_singleton_deltas = 20;

    uint32 id = 1;
    add_data_rowset(id++, false, 4);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 3);
    add_data_rowset(id++, false, 2);
    add_data_rowset(id++, false, 2);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);
    add_data_rowset(id++, false, 1);
    add_delete_rowset(id++);
    add_data_rowset(id++, false, 1);
    add_data_rowset(id++, false, 1);

    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSIGN_OR_ABORT(auto allowed, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto base_rowsets, allowed->pick_rowsets());
    ASSERT_EQ(10, base_rowsets.size());
    EXPECT_EQ(1, base_rowsets.front()->id());
    EXPECT_TRUE(allowed->picked_base_compaction());

    // forbidden time range: the only other level is [11, 12], which is too small to be compacted
    ASSIGN_OR_ABORT(auto forbidden, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false, false, false));
    ASSIGN_OR_ABORT(auto forbidden_rowsets, forbidden->pick_rowsets());
    EXPECT_TRUE(forbidden_rowsets.empty());
    EXPECT_FALSE(forbidden->picked_base_compaction());

    // inside the minimum interval the base level is neither picked nor reported as the compaction score, and
    // [11, 12] is below the minimum an automatic compaction picks, so the score is 0
    config::base_compaction_interval_seconds_since_last_operation = 3600;
    _tablet_metadata->set_last_base_compaction_time(time(nullptr));
    EXPECT_EQ(0, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(auto cooling, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto cooling_rowsets, cooling->pick_rowsets());
    EXPECT_TRUE(cooling_rowsets.empty());
    EXPECT_FALSE(cooling->picked_base_compaction());

    _tablet_metadata->set_last_base_compaction_time(time(nullptr) - 3601);
    EXPECT_EQ(10, compaction_score(_tablet_mgr.get(), _tablet_metadata));
    ASSIGN_OR_ABORT(auto ready, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, false));
    ASSIGN_OR_ABORT(auto ready_rowsets, ready->pick_rowsets());
    ASSERT_EQ(10, ready_rowsets.size());
    EXPECT_TRUE(ready->picked_base_compaction());

    // an explicit manual compaction ignores both restrictions
    _tablet_metadata->set_last_base_compaction_time(time(nullptr));
    ASSIGN_OR_ABORT(auto manual, CompactionPolicy::create(_tablet_mgr.get(), _tablet_metadata, true, false, false));
    ASSIGN_OR_ABORT(auto manual_rowsets, manual->pick_rowsets());
    ASSERT_EQ(12, manual_rowsets.size());
    EXPECT_EQ(1, manual_rowsets.front()->id());
    EXPECT_TRUE(manual->picked_base_compaction());
}

// Build a primary-key tablet whose rowsets carry explicit num_dels (so the policy does not need
// real delete-vector files) and verify PrimaryCompactionPolicy switches to base compaction --
// reclaiming the delete-bearing rowsets, most deleted rows first -- when the tablet's delete ratio
// or absolute delete-row count crosses its threshold while
// lake_pk_compaction_base_enable_delete_trigger is on, or when a base compaction is forced even
// with the switch off, while leaving the clean small rowsets alone.
TEST_F(LakeCompactionPolicyTest, test_pk_base_compaction_triggers) {
    // Restore the base-compaction configs on every exit path, including a mid-test ASSERT failure,
    // so modified values don't leak into other tests.
    struct ConfigGuard {
        bool enable_delete_trigger = config::lake_pk_compaction_base_enable_delete_trigger;
        double ratio = config::lake_pk_compaction_base_delete_ratio_threshold;
        int64_t rows = config::lake_pk_compaction_base_delete_rows_threshold;
        ~ConfigGuard() {
            config::lake_pk_compaction_base_enable_delete_trigger = enable_delete_trigger;
            config::lake_pk_compaction_base_delete_ratio_threshold = ratio;
            config::lake_pk_compaction_base_delete_rows_threshold = rows;
        }
    } config_guard;

    constexpr int64_t kBig = 100 * 1024 * 1024; // 100 MB
    constexpr int64_t kSmall = 2 * 1024 * 1024; // 2 MB
    // Big value that effectively disables the threshold it is assigned to.
    constexpr int64_t kDisabledRows = 1'000'000'000LL;
    constexpr double kDisabledRatio = 0.99;

    auto metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    metadata->set_version(2);
    struct RowsetSpec {
        uint32_t id;
        int64_t num_rows;
        int64_t num_dels;
        int64_t data_size;
    };
    // rowset 1: 80% deleted (3.2M dels), rowset 2: 50% deleted (2.0M dels) -- both delete-bearing;
    // rowsets 3,4: fresh, clean small rowsets with no deletes.
    // Tablet aggregate: sum(num_dels) = 5.2M, sum(num_rows) = 8.1M -> ratio ~= 0.64.
    const std::vector<RowsetSpec> specs = {
            {1, 4000000, 3200000, kBig}, {2, 4000000, 2000000, kBig}, {3, 50000, 0, kSmall}, {4, 50000, 0, kSmall}};
    for (const auto& s : specs) {
        auto* r = metadata->mutable_rowsets()->Add();
        r->set_id(s.id);
        r->set_overlapped(false);
        r->add_segment_metas()->set_filename("seg");
        r->set_num_rows(s.num_rows);
        r->set_num_dels(s.num_dels);
        r->set_data_size(s.data_size);
    }
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    // Base compaction is a full merge of all rowsets, ordered by absolute delete-row count
    // (num_dels) descending: the two delete-bearing rowsets (1 with 3.2M, then 2 with 2.0M) come
    // first, ahead of the clean rowsets 3 and 4 (num_dels 0, either order). All four fit within the
    // result-bytes budget, so all four are picked.
    auto expect_base_pick = [](const std::vector<RowsetPtr>& rowsets) {
        ASSERT_EQ(4, rowsets.size());
        EXPECT_EQ(1, rowsets[0]->id());
        EXPECT_EQ(2, rowsets[1]->id());
        // The remaining two are the clean rowsets 3 and 4, in either order.
        EXPECT_EQ(7, rowsets[2]->id() + rowsets[3]->id());
    };

    // Case A: ratio trigger. Aggregate ratio (0.64) >= ratio threshold (0.5); count trigger off.
    config::lake_pk_compaction_base_enable_delete_trigger = true;
    config::lake_pk_compaction_base_delete_ratio_threshold = 0.5;
    config::lake_pk_compaction_base_delete_rows_threshold = kDisabledRows;
    ASSIGN_OR_ABORT(auto ratio_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto ratio_rowsets, ratio_policy->pick_rowsets());
    expect_base_pick(ratio_rowsets);
    EXPECT_TRUE(ratio_policy->picked_base_compaction());

    metadata->set_last_base_compaction_time(time(nullptr));
    config::base_compaction_interval_seconds_since_last_operation = 3600;
    ASSIGN_OR_ABORT(auto cooling_policy, CompactionPolicy::create(_tablet_mgr.get(), metadata, false));
    ASSIGN_OR_ABORT(auto cooling_rowsets, cooling_policy->pick_rowsets());
    EXPECT_TRUE(cooling_rowsets.empty());
    EXPECT_FALSE(cooling_policy->picked_base_compaction());

    metadata->clear_last_base_compaction_time();
    ASSIGN_OR_ABORT(auto forbidden_policy, CompactionPolicy::create(_tablet_mgr.get(), metadata, false, false, false));
    ASSIGN_OR_ABORT(auto forbidden_rowsets, forbidden_policy->pick_rowsets());
    EXPECT_TRUE(forbidden_rowsets.empty());
    EXPECT_FALSE(forbidden_policy->picked_base_compaction());

    // Case B: absolute-count trigger (the hot-table case). Aggregate ratio (0.64) < ratio threshold
    // (0.99) so the ratio does NOT trigger, but sum(num_dels)=5.2M >= count threshold (1M) does --
    // this is exactly the account case where a low aggregate ratio hides a large absolute delete
    // volume.
    config::lake_pk_compaction_base_enable_delete_trigger = true;
    config::lake_pk_compaction_base_delete_ratio_threshold = kDisabledRatio;
    config::lake_pk_compaction_base_delete_rows_threshold = 1000000;
    ASSIGN_OR_ABORT(auto count_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto count_rowsets, count_policy->pick_rowsets());
    expect_base_pick(count_rowsets);

    // Case C: force_base_compaction (from ALTER ... COMPACT) triggers base even with the delete
    // trigger switched off, both thresholds disabled, and the automatic window/interval closed.
    config::lake_pk_compaction_base_enable_delete_trigger = false;
    config::lake_pk_compaction_base_delete_ratio_threshold = kDisabledRatio;
    config::lake_pk_compaction_base_delete_rows_threshold = kDisabledRows;
    metadata->set_last_base_compaction_time(time(nullptr));
    ASSIGN_OR_ABORT(auto forced_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), metadata, true /* force_base_compaction */, false,
                                             false /* allow_base_compaction */));
    ASSIGN_OR_ABORT(auto forced_rowsets, forced_policy->pick_rowsets());
    expect_base_pick(forced_rowsets);
    EXPECT_TRUE(forced_policy->picked_base_compaction());
    metadata->clear_last_base_compaction_time();

    // Case D: delete trigger on but neither threshold met, and no force -> cumulative (size-tiered)
    // selection, which does NOT force-pick the delete-heavy rowsets. With only 4 non-overlapped
    // segments (< lake_pk_compaction_min_input_segments), size-tiered declines to compact, so the
    // result is empty -- proving the base pick was not taken.
    config::lake_pk_compaction_base_enable_delete_trigger = true;
    config::lake_pk_compaction_base_delete_ratio_threshold = kDisabledRatio;
    config::lake_pk_compaction_base_delete_rows_threshold = kDisabledRows;
    ASSIGN_OR_ABORT(auto cumulative_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto cumulative_rowsets, cumulative_policy->pick_rowsets());
    EXPECT_TRUE(cumulative_rowsets.empty());

    // Case E: delete trigger switched off. Both thresholds are met (ratio 0.64 >= 0.5 and
    // sum(num_dels)=5.2M >= 1M), yet without a forced base compaction the policy stays on
    // cumulative selection, whose result is empty here as in case D.
    config::lake_pk_compaction_base_enable_delete_trigger = false;
    config::lake_pk_compaction_base_delete_ratio_threshold = 0.5;
    config::lake_pk_compaction_base_delete_rows_threshold = 1000000;
    ASSIGN_OR_ABORT(auto trigger_off_policy,
                    CompactionPolicy::create(_tablet_mgr.get(), metadata, false /* force_base_compaction */));
    ASSIGN_OR_ABORT(auto trigger_off_rowsets, trigger_off_policy->pick_rowsets());
    EXPECT_TRUE(trigger_off_rowsets.empty());
}

TEST_F(LakeCompactionPolicyTest, test_unshare_picks_complete_shared_rowsets_only) {
    auto metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    metadata->set_version(2);
    metadata->mutable_range();

    auto add_rowset = [&](uint32_t id, std::initializer_list<bool> shared_segments) {
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(id);
        rowset->set_num_rows(10);
        rowset->set_data_size(100);
        rowset->set_overlapped(shared_segments.size() > 1);
        for (bool shared : shared_segments) {
            auto* segment = rowset->add_segment_metas();
            segment->set_filename("rowset_" + std::to_string(id) + "_segment_" +
                                  std::to_string(rowset->segment_metas_size()));
            segment->set_shared(shared);
        }
    };
    add_rowset(1, {false});
    add_rowset(2, {true});
    add_rowset(3, {false, true, false});
    add_rowset(4, {false, false});

    ASSIGN_OR_ABORT(auto policy, CompactionPolicy::create(_tablet_mgr.get(), metadata, false, true));
    ASSIGN_OR_ABORT(auto rowsets, policy->pick_rowsets());
    ASSERT_EQ(2, rowsets.size());
    EXPECT_EQ(2, rowsets[0]->id());
    EXPECT_EQ(3, rowsets[1]->id());
    // A mixed rowset is selected as one complete Rowset object, never as an
    // individual shared-segment slice.
    EXPECT_EQ(3, rowsets[1]->num_segments());
}

// Fills `metadata` with rowsets that hold different kinds of files. Rowset 1 is private; 2 has a
// shared del file; 3 holds nothing but a shared del file; 4 and 5 are private segments whose
// rssid carries a shared DCG / IDG sidecar; 6 is private with a private del file.
static void add_rowsets_holding_shared_files(TabletMetadataPB* metadata) {
    auto add_rowset = [&](uint32_t id, bool with_segment, std::initializer_list<bool> shared_dels) {
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(id);
        rowset->set_num_rows(10);
        rowset->set_data_size(100);
        if (with_segment) {
            auto* segment = rowset->add_segment_metas();
            segment->set_filename("rowset_" + std::to_string(id) + "_segment_0");
            segment->set_shared(false);
        }
        for (bool shared : shared_dels) {
            auto* del = rowset->add_del_files();
            del->set_name("rowset_" + std::to_string(id) + "_del_" + std::to_string(rowset->del_files_size()));
            del->set_shared(shared);
        }
    };
    add_rowset(1, true, {});
    add_rowset(2, true, {true});
    add_rowset(3, false, {true});
    add_rowset(4, true, {});
    add_rowset(5, true, {});
    add_rowset(6, true, {false});

    auto& dcg = (*metadata->mutable_dcg_meta()->mutable_dcgs())[4];
    dcg.add_column_files("dcg.cols");
    dcg.add_shared_files(true);
    (*metadata->mutable_idg_meta()->mutable_idgs())[5].add_entries()->set_shared_file(true);
}

TEST_F(LakeCompactionPolicyTest, test_unshare_picks_rowsets_holding_any_shared_file) {
    auto metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    metadata->set_version(2);
    metadata->mutable_range();
    add_rowsets_holding_shared_files(metadata.get());

    UnshareCompactionPolicy policy(_tablet_mgr.get(), metadata);
    ASSIGN_OR_ABORT(auto rowsets, policy.pick_rowsets());
    std::vector<uint32_t> ids;
    for (const auto& rowset : rowsets) {
        ids.push_back(rowset->id());
    }
    EXPECT_EQ((std::vector<uint32_t>{2, 3, 4, 5}), ids);
}

TEST_F(LakeCompactionPolicyTest, test_unshare_with_separate_sort_key_picks_shared_segments_only) {
    auto metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    metadata->set_version(2);
    metadata->mutable_range();
    // Column 1 is a value column, so the sort key differs from the primary key.
    metadata->mutable_schema()->add_sort_key_idxes(1);
    add_rowsets_holding_shared_files(metadata.get());
    auto* rowset = metadata->add_rowsets();
    rowset->set_id(7);
    rowset->set_num_rows(10);
    rowset->set_data_size(100);
    auto* segment = rowset->add_segment_metas();
    segment->set_filename("rowset_7_segment_0");
    segment->set_shared(true);

    UnshareCompactionPolicy policy(_tablet_mgr.get(), metadata);
    ASSIGN_OR_ABORT(auto rowsets, policy.pick_rowsets());
    ASSERT_EQ(1, rowsets.size());
    EXPECT_EQ(7, rowsets[0]->id());
}

// Outside primary-key tablets the input rowsets of a compaction have to be adjacent, and a delete predicate may only be
// dropped together with every rowset before it. `layout` has one letter per rowset: s(hared), p(rivate) or d(elete).
TEST_F(LakeCompactionPolicyTest, test_unshare_of_non_primary_key_tablets_picks_one_run) {
    auto picked = [&](KeysType keys_type, const std::string& layout) {
        auto metadata = generate_simple_tablet_metadata(keys_type);
        metadata->set_version(2);
        metadata->mutable_range();
        for (size_t i = 0; i < layout.size(); ++i) {
            auto* rowset = metadata->add_rowsets();
            rowset->set_id(100 - i); // the array order counts, not the ids
            if (layout[i] == 'd') {
                rowset->mutable_delete_predicate()->set_version(1);
                continue;
            }
            rowset->set_num_rows(10);
            rowset->set_data_size(100);
            auto* segment = rowset->add_segment_metas();
            segment->set_filename(fmt::format("segment_{}", i));
            segment->set_shared(layout[i] == 's');
        }
        std::string result(layout.size(), '-');
        auto policy = CompactionPolicy::create(_tablet_mgr.get(), metadata, false, true);
        EXPECT_OK(policy.status());
        if (!policy.ok()) return result;
        auto rowsets = (*policy)->pick_rowsets();
        EXPECT_OK(rowsets.status());
        for (size_t i = 0; i < rowsets->size(); ++i) {
            result[(*rowsets)[i]->index()] = '+';
            EXPECT_EQ((*rowsets)[0]->index() + i, (*rowsets)[i]->index());
        }
        auto runs_as_unshare = CompactionPolicy::runs_as_unshare(*metadata, true, true /* force_base_compaction */);
        EXPECT_OK(runs_as_unshare.status());
        EXPECT_EQ(!rowsets->empty(), *runs_as_unshare);
        return result;
    };
    for (auto keys_type : {DUP_KEYS, AGG_KEYS, UNIQUE_KEYS}) {
        SCOPED_TRACE(KeysType_Name(keys_type));
        EXPECT_EQ("-+++-", picked(keys_type, "pspsp"));
        EXPECT_EQ("+", picked(keys_type, "s"));
        EXPECT_EQ("---", picked(keys_type, "pdp"));
        // Every predicate goes, together with everything before it.
        EXPECT_EQ("++-", picked(keys_type, "dsp"));
        EXPECT_EQ("+++-", picked(keys_type, "pdsp"));
        EXPECT_EQ("++++-", picked(keys_type, "psdsp"));
        EXPECT_EQ("+++++-", picked(keys_type, "pspddp"));
        EXPECT_EQ("+++", picked(keys_type, "sds"));
    }
}

// Rowsets of the maximum size count as compacted, so no ordinary compaction picks them, not even a forced one.
TEST_F(LakeCompactionPolicyTest, test_unshare_picks_large_shared_rowsets) {
    auto metadata = generate_simple_tablet_metadata(DUP_KEYS);
    metadata->set_version(2);
    metadata->mutable_range();
    for (int i = 0; i < 2; ++i) {
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(i + 1);
        rowset->set_num_rows(10);
        rowset->set_data_size(config::lake_compaction_max_rowset_size);
        auto* segment = rowset->add_segment_metas();
        segment->set_filename(fmt::format("segment_{}", i));
        segment->set_shared(true);
    }
    ASSIGN_OR_ABORT(auto forced, CompactionPolicy::create(_tablet_mgr.get(), metadata, true, false));
    ASSIGN_OR_ABORT(auto forced_rowsets, forced->pick_rowsets());
    EXPECT_TRUE(forced_rowsets.empty());
    ASSIGN_OR_ABORT(auto unshare, CompactionPolicy::create(_tablet_mgr.get(), metadata, true, true));
    ASSIGN_OR_ABORT(auto unshare_rowsets, unshare->pick_rowsets());
    EXPECT_EQ(2, unshare_rowsets.size());
}

TEST_F(LakeCompactionPolicyTest, test_unshare_rejects_unsupported_metadata) {
    for (auto keys_type : {PRIMARY_KEYS, DUP_KEYS}) {
        auto no_range = generate_simple_tablet_metadata(keys_type);
        EXPECT_FALSE(CompactionPolicy::create(_tablet_mgr.get(), no_range, false, true).ok());
    }

    // The sort key of a duplicate key table does not limit UNSHARE, and a shared index file alone is work for it.
    auto dup_idg = generate_simple_tablet_metadata(DUP_KEYS);
    dup_idg->mutable_range();
    dup_idg->mutable_schema()->add_sort_key_idxes(1);
    auto* rowset = dup_idg->add_rowsets();
    rowset->set_id(1);
    rowset->add_segment_metas()->set_filename("private.dat");
    (*dup_idg->mutable_idg_meta()->mutable_idgs())[1].add_entries()->set_shared_file(true);
    ASSIGN_OR_ABORT(auto has_work, UnshareCompactionPolicy::has_work(*dup_idg));
    EXPECT_TRUE(has_work);
    ASSIGN_OR_ABORT(auto dup_policy, CompactionPolicy::create(_tablet_mgr.get(), dup_idg, false, true));
    ASSIGN_OR_ABORT(auto dup_rowsets, dup_policy->pick_rowsets());
    EXPECT_EQ(1, dup_rowsets.size());

    // DCG and IDG metadata are accepted when ORDER BY is the primary key, and still refused when the
    // tablet has a separate sort key.
    for (bool separate_sort_key : {false, true}) {
        SCOPED_TRACE(separate_sort_key);
        auto dcg = generate_simple_tablet_metadata(PRIMARY_KEYS);
        dcg->mutable_range();
        (*dcg->mutable_dcg_meta()->mutable_dcgs())[1].add_column_files("dcg.cols");
        auto idg = generate_simple_tablet_metadata(PRIMARY_KEYS);
        idg->mutable_range();
        (*idg->mutable_idg_meta()->mutable_idgs())[1].add_entries()->set_index_file("idg.idx");
        if (separate_sort_key) {
            // Column 1 is a value column, so the sort key differs from the primary key.
            dcg->mutable_schema()->add_sort_key_idxes(1);
            idg->mutable_schema()->add_sort_key_idxes(1);
        }
        for (const auto& metadata : {dcg, idg}) {
            auto status = CompactionPolicy::create(_tablet_mgr.get(), metadata, false, true);
            if (separate_sort_key) {
                ASSERT_FALSE(status.ok());
                EXPECT_TRUE(status.status().is_not_supported()) << status.status();
            } else {
                EXPECT_OK(status.status());
            }
        }
    }

    // Empty DCG and IDG metadata does not count.
    auto empty = generate_simple_tablet_metadata(PRIMARY_KEYS);
    empty->mutable_range();
    empty->mutable_schema()->add_sort_key_idxes(1);
    empty->mutable_dcg_meta();
    empty->mutable_idg_meta();
    EXPECT_OK(CompactionPolicy::create(_tablet_mgr.get(), empty, false, true).status());
}

// The guard that keeps everyday compaction off a split's inherited files. Without it an ordinary
// compaction on an ORDER BY != PK child reads the shared segments whole (the tablet range is
// withheld for that shape and the row filter is only built for UNSHARE), folds the siblings' rows
// into a private output, and UNSHARE then skips that rowset because it no longer carries a shared
// segment -- so those rows are served by the wrong child after cutover.
// Its own on-disk root, not LakeCompactionPolicyTest's. The test binary runs each case in its own
// process but several at once from the same working directory, and every fixture in that family
// clears the same RELATIVE directory in SetUp -- so one process's clear_and_init_test_dir() deletes
// the meta/ another has just created. Adding cases to the shared root widens that window.
class OrdinaryCompactionSharedWindowTest : public TestBase {
public:
    OrdinaryCompactionSharedWindowTest() : TestBase(kOwnTestDirectory) {}

protected:
    constexpr static const char* const kOwnTestDirectory = "test_ordinary_compaction_shared_window";

    void SetUp() override { clear_and_init_test_dir(); }
    void TearDown() override { remove_test_dir_ignore_error(); }

    // Delete-bearing rowsets plus force_base_compaction below, so that WITHOUT the guard the picker
    // is guaranteed to select all of them. Otherwise an empty result would not distinguish "the
    // guard blocked it" from "the size-tiered policy had nothing worth merging", and the test would
    // pass for the wrong reason.
    MutableTabletMetadataPtr make_metadata(bool separate_sort_key, bool shared_segment) {
        constexpr int64_t kBig = 100 * 1024 * 1024;
        auto metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
        metadata->set_version(2);
        metadata->mutable_range();
        // c0 is the only key column; ORDER BY the value column c1 is what makes the sort key
        // separate from the primary key -- the shape whose range has no rowid interval.
        if (separate_sort_key) {
            metadata->mutable_schema()->add_sort_key_idxes(1);
        }
        for (uint32_t id = 1; id <= 2; ++id) {
            auto* rowset = metadata->add_rowsets();
            rowset->set_id(id);
            rowset->set_overlapped(false);
            rowset->set_num_rows(4000000);
            rowset->set_num_dels(3200000);
            rowset->set_data_size(kBig);
            auto* segment = rowset->add_segment_metas();
            segment->set_filename("rowset_" + std::to_string(id) + "_segment_0");
            segment->set_num_rows(4000000);
            segment->set_shared(shared_segment);
        }
        return metadata;
    }

    std::vector<RowsetPtr> pick(const MutableTabletMetadataPtr& metadata) {
        auto policy_or = CompactionPolicy::create(_tablet_mgr.get(), metadata, /*force_base_compaction=*/true,
                                                  /*is_unshare=*/false);
        CHECK(policy_or.ok()) << policy_or.status();
        auto rowsets_or = policy_or.value()->pick_rowsets();
        CHECK(rowsets_or.ok()) << rowsets_or.status();
        return std::move(rowsets_or.value());
    }
};

// The control: nothing shared, so the guard does not apply and the picker takes both rowsets. This
// is what makes the two assertions below meaningful.
TEST_F(OrdinaryCompactionSharedWindowTest, test_picks_normally_when_no_segment_is_shared) {
    auto metadata = make_metadata(/*separate_sort_key=*/true, /*shared_segment=*/false);
    ASSERT_TRUE(TabletSchema::create(metadata->schema())->has_separate_sort_key());
    EXPECT_EQ(2, pick(metadata).size()) << "the guard must not outlive the shared window";
}

// The fix itself: ordinary compaction must not touch a split's inherited files, because it would
// fold the siblings' rows into a private output that the UNSHARE pass then skips.
TEST_F(OrdinaryCompactionSharedWindowTest, test_blocked_while_shared_segments_await_unshare) {
    auto metadata = make_metadata(/*separate_sort_key=*/true, /*shared_segment=*/true);
    EXPECT_TRUE(pick(metadata).empty()) << "ordinary compaction must wait for UNSHARE";
}

// A plain split keeps the range in sort-key space, so _apply_tablet_range still narrows to a rowid
// interval and ordinary compaction is not reading whole shared segments. Blocking here would stall
// every ranged primary-key table that ever split, for nothing.
TEST_F(OrdinaryCompactionSharedWindowTest, test_does_not_block_when_the_sort_key_is_the_primary_key) {
    auto metadata = make_metadata(/*separate_sort_key=*/false, /*shared_segment=*/true);
    ASSERT_FALSE(TabletSchema::create(metadata->schema())->has_separate_sort_key());
    EXPECT_EQ(2, pick(metadata).size()) << "the guard is only for the shape whose range has no rowid interval";
}

// A tablet merge stamps its range onto every rowset it emits (update_rowset_range at
// tablet_merger.cpp:454), never marks a segment shared, and nothing under be/src/storage/lake ever
// clears a rowset's range. So waiting on a rowset's range rather than on its shared segments would
// stall this tablet's ordinary compaction for good -- and FE schedules an UNSHARE only from a split,
// so nothing would ever release it.
TEST_F(OrdinaryCompactionSharedWindowTest, test_does_not_block_on_a_merge_product) {
    auto metadata = make_metadata(/*separate_sort_key=*/true, /*shared_segment=*/false);
    for (auto& rowset : *metadata->mutable_rowsets()) {
        rowset.mutable_range()->CopyFrom(metadata->range());
    }
    ASSERT_TRUE(TabletSchema::create(metadata->schema())->has_separate_sort_key());
    ASSERT_TRUE(metadata->rowsets(0).has_range());
    EXPECT_EQ(2, pick(metadata).size()) << "a merge product's range must not stall ordinary compaction";
}

} // namespace starrocks::lake
