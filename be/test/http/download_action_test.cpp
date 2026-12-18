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

#include "http/download_action.h"

#include <event2/http.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <string>
#include <vector>

#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_http_fwd.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_method.h"
#include "platform/http/http_request.h"
#include "platform/http/http_status.h"

namespace starrocks {

extern void (*s_injected_send_reply)(HttpRequest*, HttpStatus, std::string_view);

namespace {

std::atomic<int> k_reply_count{0};
std::string k_reply_body;

void count_send_reply(HttpRequest* request, HttpStatus status, std::string_view content) {
    k_reply_count.fetch_add(1);
    k_reply_body = std::string(content);
}

} // namespace

class DownloadActionTest : public testing::Test {
protected:
    void SetUp() override {
        _test_dir = (std::filesystem::temp_directory_path() /
                     ("starrocks_download_action_test_" + std::to_string(::getpid())))
                            .string();
        std::filesystem::remove_all(_test_dir);
        std::filesystem::create_directories(_test_dir);
        _old_enable_token_check = config::enable_token_check;
        k_reply_count.store(0);
        k_reply_body.clear();
    }

    void TearDown() override {
        s_injected_send_reply = nullptr;
        config::enable_token_check = _old_enable_token_check;
        std::filesystem::remove_all(_test_dir);
    }

    std::string _test_dir;
    bool _old_enable_token_check = true;
};

TEST_F(DownloadActionTest, handle_normal_returns_when_is_directory_fails) {
    const std::string sub_dir = _test_dir + "/snapshot";
    std::filesystem::create_directories(sub_dir);

    config::enable_token_check = false;
    s_injected_send_reply = count_send_reply;

    SyncPoint::GetInstance()->SetCallBack("DownloadAction::handle_normal:before_is_directory",
                                          [&](void*) { std::filesystem::remove_all(sub_dir); });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sp([]() {
        SyncPoint::GetInstance()->ClearCallBack("DownloadAction::handle_normal:before_is_directory");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    evhttp_request* ev_req = evhttp_request_new(nullptr, nullptr);
    DeferOp free_req([&]() { evhttp_request_free(ev_req); });

    DownloadAction action(std::vector<std::string>{_test_dir});
    HttpRequest req(ev_req);
    req.set_method(HttpMethod::GET);
    req.set_handler(&action);
    req.add_param("file", sub_dir);

    action.handle(&req);

    EXPECT_EQ(1, k_reply_count.load());
    EXPECT_FALSE(k_reply_body.empty());
}

} // namespace starrocks
