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

#include "connector/lance/lance_data_cache.h"

#ifdef SR_LANCE_HAS_SCAN_OPTIONS

#include <gtest/gtest.h>

#include <array>
#include <stdexcept>

#include "base/testutil/assert.h"
#include "cache/disk_cache/block_cache.h"
#include "common/runtime_profile.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/PlanNodes_types.h"

namespace starrocks {
namespace {

class TestDiskCache final : public LocalDiskCacheEngine {
public:
    Status write(const std::string& key, const IOBuffer& buffer, DiskCacheWriteOptions* options) override {
        if (fail) return Status::IOError("cache full");
        entry = key;
        bytes.raw_buf() = buffer.const_raw_buf();
        write_options = *options;
        return Status::OK();
    }

    Status read(const std::string& key, size_t offset, size_t size, IOBuffer* result, DiskCacheReadOptions*) override {
        if (fail) throw std::runtime_error("cache read failed");
        if (key != entry || offset != 0) return Status::NotFound("cache miss");
        result->append(bytes);
        return Status::OK();
    }

    bool is_initialized() const override { return true; }
    bool exist(const std::string& key) const override { return entry == key; }
    Status remove(const std::string&) override { return Status::OK(); }
    Status update_disk_spaces(const std::vector<DirSpace>&) override { return Status::OK(); }
    Status update_inline_cache_count_limit(int32_t) override { return Status::OK(); }
    Status update_lru_shard_refill(bool, uint32_t, uint32_t) override { return Status::OK(); }
    const DataCacheDiskMetrics cache_metrics() const override { return {}; }
    void record_read_remote(size_t, int64_t) override {}
    void record_read_cache(size_t, int64_t) override {}
    Status shutdown() override { return Status::OK(); }
    bool has_disk_cache() const override { return true; }
    bool available() const override { return enabled; }
    void disk_spaces(std::vector<DirSpace>*) const override {}
    size_t lookup_count() const override { return 0; }
    size_t hit_count() const override { return 0; }
    Status prune() override { return Status::OK(); }

    bool enabled = true;
    bool fail = false;
    std::string entry;
    IOBuffer bytes;
    DiskCacheWriteOptions write_options;
};

TEST(LanceDataCacheTest, HonorsSessionAndScanOptions) {
    TQueryOptions query;
    THdfsScanNode scan;
    BlockCache blocks;
    auto disk = std::make_shared<TestDiskCache>();
    ASSERT_OK(blocks.init({.block_size = 4096}, disk, nullptr));
    EXPECT_FALSE(LanceDataCache::create(query, scan, &blocks));
    query.__set_enable_scan_datacache(true);
    EXPECT_FALSE(LanceDataCache::create(query, scan, nullptr));
    disk->enabled = false;
    EXPECT_FALSE(LanceDataCache::create(query, scan, &blocks));
    disk->enabled = true;
    query.__set_enable_populate_datacache(true);
    auto legacy = LanceDataCache::create(query, scan, &blocks);
    ASSERT_TRUE(legacy);
    EXPECT_NE(nullptr, legacy->callbacks().write);
    TDataCacheOptions options;
    options.__set_enable_populate_datacache(false);
    scan.__set_datacache_options(options);
    auto read_only = LanceDataCache::create(query, scan, &blocks);
    ASSERT_TRUE(read_only);
    EXPECT_NE(nullptr, read_only->callbacks().read);
    EXPECT_EQ(nullptr, read_only->callbacks().write);
    query.__set_enable_scan_datacache(false);
    EXPECT_FALSE(LanceDataCache::create(query, scan, &blocks));
}

TEST(LanceDataCacheTest, OwnsDataAndRetainsContextAcrossClose) {
    auto disk = std::make_shared<TestDiskCache>();
    std::weak_ptr<TestDiskCache> lifetime = disk;
    BlockCache blocks;
    ASSERT_OK(blocks.init({.block_size = 4096}, disk, nullptr));
    TQueryOptions query;
    query.__set_enable_scan_datacache(true);
    query.__set_enable_populate_datacache(true);
    query.__set_enable_datacache_async_populate_mode(true);
    query.__set_datacache_priority(1);
    query.__set_datacache_ttl_seconds(60);
    auto cache = LanceDataCache::create(query, THdfsScanNode{}, &blocks);
    ASSERT_TRUE(cache);
    auto cb = cache->callbacks();
    const std::string digest(32, '\0');
    const SrLanceString key{digest.data(), digest.size()};
    std::array<uint8_t, 4> data = {1, 2, 3, 4};
    std::array<uint8_t, 4> out{};
    EXPECT_FALSE(cb.read(cb.context, key, out.data(), out.size()));
    cb.write(cb.context, key, data.data(), data.size());
    data.fill(0);
    EXPECT_TRUE(disk->write_options.async);
    EXPECT_EQ(1, disk->write_options.priority);
    EXPECT_EQ(60, disk->write_options.ttl_seconds);
    EXPECT_TRUE(cb.read(cb.context, key, out.data(), out.size()));
    EXPECT_EQ((std::array<uint8_t, 4>{1, 2, 3, 4}), out);
    EXPECT_FALSE(cb.read(cb.context, key, out.data(), 3));
    disk->fail = true;
    EXPECT_FALSE(cb.read(cb.context, key, out.data(), out.size()));
    cb.write(cb.context, key, data.data(), data.size());
    disk->fail = false;
    RuntimeProfile profile("Lance");
    cache->update_profile(&profile);
    EXPECT_EQ(4, profile.get_counter("DataCacheReadBytes")->value());
    EXPECT_EQ(11, profile.get_counter("DataCacheMissBytes")->value());
    EXPECT_EQ(4, profile.get_counter("DataCacheWriteBytes")->value());
    EXPECT_EQ(4, profile.get_counter("DataCacheWriteFailBytes")->value());

    cb.retain(cb.context);
    cache = nullptr;
    disk.reset();
    ASSERT_OK(blocks.shutdown());
    EXPECT_FALSE(lifetime.expired());
    EXPECT_TRUE(cb.read(cb.context, key, out.data(), out.size()));
    cb.release(cb.context);
    EXPECT_TRUE(lifetime.expired());
}
} // namespace
} // namespace starrocks

#endif // SR_LANCE_HAS_SCAN_OPTIONS
