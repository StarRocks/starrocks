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

#include "cache/disk_cache/starcache_engine.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "common/config_cache_fwd.h"
#include "common/config_staros_worker_fwd.h"
#include "fs/fs_util.h"

namespace starrocks {

class StarCacheEngineTest : public ::testing::Test {
protected:
    void SetUp() override;
    void TearDown() override;

    void _init_local_cache();
    static std::string _int_to_string(size_t length, int num);

    std::string _cache_dir = "./starcache_engine_test";
    std::shared_ptr<StarCacheEngine> _cache;

    int64_t _mem_quota = 64 * 1024 * 1024;
};

void StarCacheEngineTest::SetUp() {
    ASSERT_OK(fs::create_directories(_cache_dir));
    _init_local_cache();
}

void StarCacheEngineTest::TearDown() {
    ASSERT_OK(_cache->shutdown());
    ASSERT_OK(fs::remove_all(_cache_dir));
}

std::string StarCacheEngineTest::_int_to_string(size_t length, int num) {
    std::ostringstream oss;
    oss << std::setw(length) << std::setfill('0') << num;
    return oss.str();
}

void StarCacheEngineTest::_init_local_cache() {
    DiskCacheOptions options = TestCacheUtils::create_simple_options(256 * KB, _mem_quota);
    options.dir_spaces.push_back({.path = _cache_dir, .size = 50 * MB});

    _cache = std::make_shared<StarCacheEngine>();
    ASSERT_OK(_cache->init(options));
}

static void empty_deleter(void*) {}

TEST_F(StarCacheEngineTest, adjust_inline_cache_count_limit) {
    std::string key = "inline1";
    std::string val = "inline1";
    {
        IOBuffer buffer;
        buffer.append_user_data((void*)val.data(), val.size(), empty_deleter);
        ASSERT_OK(_cache->write(key, buffer, nullptr));
    }

    ASSERT_OK(_cache->update_inline_cache_count_limit(0));

    {
        IOBuffer buffer;
        ASSERT_TRUE(_cache->read(key, 0, val.size(), &buffer, nullptr).is_not_found());
    }

    ASSERT_OK(_cache->update_inline_cache_count_limit(131072));

    {
        IOBuffer buffer;
        buffer.append_user_data((void*)val.data(), val.size(), empty_deleter);
        ASSERT_OK(_cache->write(key, buffer, nullptr));
    }

    {
        IOBuffer buffer;
        ASSERT_OK(_cache->read(key, 0, val.size(), &buffer, nullptr));
    }
}

TEST_F(StarCacheEngineTest, pass_skip_fresh_block_checksum_verification) {
    for (bool skip : {false, true}) {
        DiskCacheOptions options = TestCacheUtils::create_simple_options(256 * KB, _mem_quota);
        // A sibling of the fixture's cache directory, which another instance already owns.
        options.dir_spaces.push_back({.path = _cache_dir + "_skip_fresh", .size = 50 * MB});
        options.skip_fresh_block_checksum_verification = skip;
        ASSERT_OK(fs::create_directories(options.dir_spaces[0].path));

        auto cache = std::make_shared<StarCacheEngine>();
        ASSERT_OK(cache->init(options));
        EXPECT_EQ(skip, cache->starcache_instance()->options()->skip_fresh_block_checksum_verification);
        ASSERT_OK(cache->shutdown());
        ASSERT_OK(fs::remove_all(options.dir_spaces[0].path));
    }
}

#ifdef USE_STAROS
// The unified instance is created by the BE, not by starlet, so it must take starlet's setting from the BE config.
TEST_F(StarCacheEngineTest, unified_instance_takes_starlet_skip_fresh_block_checksum_verification) {
    const bool old_unified = config::datacache_unified_instance_enable;
    const bool old_skip = config::starlet_star_cache_skip_fresh_block_checksum_verification;
    DeferOp restore([&] {
        config::datacache_unified_instance_enable = old_unified;
        config::starlet_star_cache_skip_fresh_block_checksum_verification = old_skip;
    });

    const std::string root_path = _cache_dir + "_unified";
    ASSERT_OK(fs::create_directories(root_path));
    DeferOp remove_root([&] { (void)fs::remove_all(root_path); });

    DataCache datacache;
    datacache._storage_root_paths = {root_path};
    config::starlet_star_cache_skip_fresh_block_checksum_verification = false;

    config::datacache_unified_instance_enable = true;
    ASSIGN_OR_ABORT(auto options, datacache._init_disk_cache_options());
    EXPECT_FALSE(options.skip_fresh_block_checksum_verification);

    auto cache = std::make_shared<StarCacheEngine>();
    options.mem_space_size = _mem_quota;
    for (auto& dir : options.dir_spaces) {
        dir.size = 50 * MB;
    }
    ASSERT_OK(cache->init(options));
    EXPECT_FALSE(cache->starcache_instance()->options()->skip_fresh_block_checksum_verification);
    ASSERT_OK(cache->shutdown());

    // A separate instance only serves the BE's own reads, and starlet configures its own instance.
    config::datacache_unified_instance_enable = false;
    ASSIGN_OR_ABORT(options, datacache._init_disk_cache_options());
    EXPECT_TRUE(options.skip_fresh_block_checksum_verification);
}
#endif

} // namespace starrocks
