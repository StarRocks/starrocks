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

#include "http/action/datacache_action.h"

#include <event2/http.h>
#include <event2/http_struct.h>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include "base/testutil/assert.h"
#include "cache/data_cache_hit_rate_counter.hpp"
#include "cache/disk_cache/starcache_engine.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "cache/mem_cache/lrucache_engine.h"
#include "cache/mem_cache/page_cache.h"
#include "common/brpc/brpc_stub_cache.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_request.h"

namespace starrocks {

extern void (*s_injected_send_reply)(HttpRequest*, HttpStatus, std::string_view);

namespace {
static std::string k_response_str;
static void inject_send_reply(HttpRequest* request, HttpStatus status, std::string_view content) {
    k_response_str = content;
}
} // namespace

class DataCacheActionTest : public testing::Test {
public:
    DataCacheActionTest() = default;
    ~DataCacheActionTest() override = default;
    static void SetUpTestSuite() { s_injected_send_reply = inject_send_reply; }
    static void TearDownTestSuite() { s_injected_send_reply = nullptr; }

    void SetUp() override {
        k_response_str = "";
        _evhttp_req = evhttp_request_new(nullptr, nullptr);

        auto options = TestCacheUtils::create_simple_options(256 * KB, 20 * MB);
        _cache = std::make_shared<StarCacheEngine>();
        ASSERT_OK(reinterpret_cast<StarCacheEngine*>(_cache.get())->init(options));
        _action = std::make_shared<DataCacheAction>(_cache.get(), nullptr);
        // Resetting the global adders would leave earlier samples in the one-minute windows.
        _action->_hit_rate_counter_for_test = &_counter;
    }
    void TearDown() override {
        if (_evhttp_req != nullptr) {
            evhttp_request_free(_evhttp_req);
        }
    }

    std::shared_ptr<HttpRequest> create_request(const std::string& action_name);

protected:
    evhttp_request* _evhttp_req = nullptr;
    std::shared_ptr<LocalDiskCacheEngine> _cache;
    DataCacheHitRateCounter _counter;
    std::shared_ptr<DataCacheAction> _action;
};

std::shared_ptr<HttpRequest> DataCacheActionTest::create_request(const std::string& action_name) {
    auto request = std::make_shared<HttpRequest>(_evhttp_req);
    request->set_method(HttpMethod::GET);
    request->add_param("action", action_name);
    request->set_handler(_action.get());
    return request;
}

TEST_F(DataCacheActionTest, stat_success) {
    auto request = create_request("stat");

    _action->on_header(request.get());
    _action->handle(request.get());

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("NORMAL", doc["block_cache_status"].GetString());
}

TEST_F(DataCacheActionTest, stat_page_cache_kinds) {
    LRUCacheEngine mem_cache;
    ASSERT_OK(mem_cache.init(MemCacheOptions{.mem_space_size = 1024 * 1024}));
    StoragePageCache page_cache(&mem_cache);
    auto stat = [&] {
        DataCacheAction action(_cache.get(), &mem_cache);
        HttpRequest request(_evhttp_req);
        request.set_method(HttpMethod::GET);
        request.add_param("action", "stat");
        request.set_handler(&action);
        action.on_header(&request);
        action.handle(&request);
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        return doc;
    };
    auto before = stat();
    {
        PageCacheHandle handle;
        ASSERT_OK(page_cache.insert("data", new std::vector<uint8_t>(1024), MemCacheWriteOptions{}, &handle));
        ASSERT_OK(page_cache.insert("index", new std::vector<uint8_t>(1024), MemCacheWriteOptions{}, &handle,
                                    PageCacheKind::INDEX));
        ASSERT_TRUE(page_cache.lookup("index", &handle, PageCacheKind::INDEX));
    }
    auto after = stat();
    auto delta = [&](const char* name) { return after[name].GetInt64() - before[name].GetInt64(); };
    ASSERT_EQ(2, delta("page_cache_insert_count"));
    ASSERT_GT(delta("page_cache_data_bytes"), 0);
    ASSERT_GT(delta("page_cache_index_bytes"), 0);
    ASSERT_EQ(0, delta("page_cache_data_lookup_count"));
    ASSERT_EQ(0, delta("page_cache_data_hit_count"));
    ASSERT_EQ(1, delta("page_cache_index_lookup_count"));
    ASSERT_EQ(1, delta("page_cache_index_hit_count"));

    page_cache.set_capacity(0);
    after = stat();
    ASSERT_EQ(1, delta("page_cache_evict_unused_count"));
    ASSERT_EQ(0, delta("page_cache_data_bytes"));
}

TEST_F(DataCacheActionTest, app_stat_success) {
    {
        auto request = create_request("app_stat");
        _action->on_header(request.get());
        _action->handle(request.get());

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());

        EXPECT_EQ(0, doc["block_cache_hit_bytes"].GetInt64());
        EXPECT_EQ(0, doc["block_cache_miss_bytes"].GetInt64());
        EXPECT_EQ(0, doc["block_cache_hit_rate"].GetDouble());

        EXPECT_EQ(0, doc["block_cache_hit_bytes_last_minute"].GetInt64());
        EXPECT_EQ(0, doc["block_cache_miss_bytes_last_minute"].GetInt64());
        EXPECT_EQ(0, doc["block_cache_hit_rate_last_minute"].GetDouble());

        EXPECT_EQ(0, doc["page_cache_hit_count"].GetInt64());
        EXPECT_EQ(0, doc["page_cache_miss_count"].GetInt64());
        EXPECT_EQ(0, doc["page_cache_hit_rate"].GetDouble());

        EXPECT_EQ(0, doc["page_cache_hit_count_last_minute"].GetInt64());
        EXPECT_EQ(0, doc["page_cache_miss_count_last_minute"].GetInt64());
        EXPECT_EQ(0, doc["page_cache_hit_rate_last_minute"].GetDouble());
    }

    _counter.update_block_cache_stat(3, 10);
    _counter.update_page_cache_stat(6, 10);

    {
        auto request = create_request("app_stat");
        _action->on_header(request.get());
        _action->handle(request.get());

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());

        EXPECT_EQ(3, doc["block_cache_hit_bytes"].GetInt64());
        EXPECT_EQ(10, doc["block_cache_miss_bytes"].GetInt64());
        EXPECT_EQ(0.23, doc["block_cache_hit_rate"].GetDouble());

        EXPECT_EQ(6, doc["page_cache_hit_count"].GetInt64());
        EXPECT_EQ(4, doc["page_cache_miss_count"].GetInt64());
        EXPECT_EQ(0.6, doc["page_cache_hit_rate"].GetDouble());
    }
}

TEST_F(DataCacheActionTest, stat_with_uninitialized_cache) {
    auto cache = std::make_shared<StarCacheEngine>();
    DataCacheAction action(cache.get(), nullptr);

    HttpRequest request(_evhttp_req);
    request.set_method(HttpMethod::GET);
    request.add_param("action", "stat");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Cache system is not ready", doc["error"].GetString());
}

} // namespace starrocks
