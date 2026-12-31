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

#include "agent/heartbeat_server.h"

#include "base/utility/defer_op.h"
#include "common/process_exit.h"
#include "common/system/backend_options.h"
#include "common/system/master_info.h"
#include "gen_cpp/Types_types.h"
#include "gtest/gtest.h"

namespace starrocks {

// defined in common/process_exit.cpp
extern std::atomic<bool> k_starrocks_exit;

namespace {

class ScopedHeartbeatExitState {
public:
    ~ScopedHeartbeatExitState() {
        k_starrocks_exit.store(_exit);
        if (_frontend_aware) {
            set_frontend_aware_of_exit();
        } else {
            clear_frontend_aware_of_exit();
        }
    }

private:
    const bool _exit = k_starrocks_exit.load();
    const bool _frontend_aware = is_frontend_aware_of_exit();
};

} // namespace

TEST(HeartbeatServerTest, test_shutdown_heartbeat) {
    ScopedHeartbeatExitState exit_state;
    HeartbeatServer server;
    THeartbeatResult result;
    TMasterInfo info;

    k_starrocks_exit = true;
    server.heartbeat(result, info);
    EXPECT_EQ(TStatusCode::SHUTDOWN, result.status.status_code);
    Status status(result.status);
    EXPECT_TRUE(status.is_shutdown());
}

TEST(HeartbeatServerTest, test_print_master_info_with_token_null) {
    HeartbeatServer server;
    TMasterInfo master_info;

    master_info.network_address.__set_hostname("127.0.0.1");
    master_info.network_address.__set_port(8080);
    master_info.__set_cluster_id(12345);
    master_info.__set_epoch(100);
    master_info.__set_backend_ip("192.168.1.1");

    std::string expected_output =
            "TMasterInfo(network_address=TNetworkAddress(hostname=127.0.0.1, port=8080), "
            "cluster_id=12345, epoch=100, token=<null>, backend_ip=192.168.1.1, "
            "http_port=<null>, heartbeat_flags=<null>, backend_id=<null>, "
            "min_active_txn_id=0, run_mode=<null>, disabled_disks=<null>, "
            "decommissioned_disks=<null>, encrypted=<null>, stop_regular_tablet_report=<null>, node_type=<null>)";

    EXPECT_EQ(server.print_master_info(master_info), expected_output);
}

TEST(HeartbeatServerTest, test_print_master_info_with_token_hidden) {
    HeartbeatServer server;
    TMasterInfo master_info;

    master_info.network_address.__set_hostname("127.0.0.1");
    master_info.network_address.__set_port(8080);
    master_info.__set_cluster_id(12345);
    master_info.__set_epoch(100);
    master_info.__set_token("secret_token");
    master_info.__set_backend_ip("192.168.1.1");

    std::string expected_output =
            "TMasterInfo(network_address=TNetworkAddress(hostname=127.0.0.1, port=8080), "
            "cluster_id=12345, epoch=100, token=<hidden>, backend_ip=192.168.1.1, "
            "http_port=<null>, heartbeat_flags=<null>, backend_id=<null>, "
            "min_active_txn_id=0, run_mode=<null>, disabled_disks=<null>, "
            "decommissioned_disks=<null>, encrypted=<null>, stop_regular_tablet_report=<null>, node_type=<null>)";

    EXPECT_EQ(server.print_master_info(master_info), expected_output);
}

TEST(HeartbeatServerTest, test_unmatched_node_type_heartbeat) {
    // Exercise the role check without network discovery or changes to the backend addresses.
    DeferOp restore_role([saved = BackendOptions::is_cn()] { BackendOptions::_is_cn = saved; });
    HeartbeatServer server;
    TMasterInfo master_info;

    // not set node type.
    StatusOr res = server.compare_master_info(master_info);
    EXPECT_EQ(TStatusCode::OK, res.status().code());

    BackendOptions::_is_cn = false;
    master_info.__set_node_type(TNodeType::Backend);
    res = server.compare_master_info(master_info);
    EXPECT_EQ(TStatusCode::OK, res.status().code());

    BackendOptions::_is_cn = true;
    master_info.__set_node_type(TNodeType::Compute);
    res = server.compare_master_info(master_info);
    EXPECT_EQ(TStatusCode::OK, res.status().code());

    master_info.__set_node_type(TNodeType::Backend);
    res = server.compare_master_info(master_info);
    EXPECT_EQ(TStatusCode::INTERNAL_ERROR, res.status().code());
    EXPECT_NE(std::string::npos, res.status().message().find("Unmatched node type"));
    EXPECT_NE(std::string::npos, res.status().message().find("actually CN"));

    BackendOptions::_is_cn = false;
    master_info.__set_node_type(TNodeType::Compute);
    res = server.compare_master_info(master_info);
    EXPECT_EQ(TStatusCode::INTERNAL_ERROR, res.status().code());
    EXPECT_NE(std::string::npos, res.status().message().find("Unmatched node type"));
    EXPECT_NE(std::string::npos, res.status().message().find("actually BE"));
}

// FE sends the lake ADD/DROP INDEX fast path only to nodes that report it: a node that predates the fast
// path would run the request as a regular schema change of the tablet into itself and duplicate its rows.
TEST(HeartbeatServerTest, test_report_lake_index_fast_path) {
    HeartbeatServer server;
    THeartbeatResult result;
    TMasterInfo info;
    server.heartbeat(result, info);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    ASSERT_TRUE(result.backend_info.__isset.support_lake_index_fast_path);
    EXPECT_TRUE(result.backend_info.support_lake_index_fast_path);
}

// FE aborts the stream load transactions of a node's old process when the node reports a new process uid, so the
// uid must stay the same for the life of the process.
TEST(HeartbeatServerTest, test_report_process_uid) {
    HeartbeatServer server;
    THeartbeatResult first;
    THeartbeatResult second;
    TMasterInfo info;
    server.heartbeat(first, info);
    server.heartbeat(second, info);
    ASSERT_EQ(TStatusCode::OK, first.status.status_code);
    ASSERT_TRUE(first.backend_info.__isset.process_uid);
    ASSERT_TRUE(second.backend_info.__isset.process_uid);
    EXPECT_EQ(first.backend_info.process_uid, second.backend_info.process_uid);
    EXPECT_EQ(get_process_uid(), first.backend_info.process_uid);
}

TEST(HeartbeatServerTest, test_frontend_aware_of_exit) {
    ScopedHeartbeatExitState exit_state;
    k_starrocks_exit = false;
    clear_frontend_aware_of_exit();
    ASSERT_FALSE(is_frontend_aware_of_exit());

    HeartbeatServer server;
    {
        THeartbeatResult result;
        TMasterInfo info;
        server.heartbeat(result, info);
        EXPECT_EQ(TStatusCode::OK, result.status.status_code);
        // service is running, no exit at all
        ASSERT_FALSE(is_frontend_aware_of_exit());
    }

    k_starrocks_exit = true;
    {
        THeartbeatResult result;
        TMasterInfo info;
        server.heartbeat(result, info);
        EXPECT_EQ(TStatusCode::SHUTDOWN, result.status.status_code);
        Status status(result.status);
        EXPECT_TRUE(status.is_shutdown());
        // service is in shutdown, the shutdown response is replied to the frontend
        ASSERT_TRUE(is_frontend_aware_of_exit());
    }
}

} // namespace starrocks
