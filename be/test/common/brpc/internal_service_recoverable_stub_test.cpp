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

#include "common/brpc/internal_service_recoverable_stub.h"

#include <gtest/gtest.h>

#include "base/brpc/ref_count_closure.h"
#include "base/utility/defer_op.h"
#include "common/brpc/brpc_connection_load.h"
#include "common/config_network_fwd.h"
#include "common/config_rpc_client_fwd.h"

using namespace starrocks;

class PInternalService_RecoverableStubTest : public testing::Test {
public:
    PInternalService_RecoverableStubTest() = default;
    ~PInternalService_RecoverableStubTest() override = default;
};

TEST_F(PInternalService_RecoverableStubTest, execute_command) {
    std::shared_ptr<starrocks::PInternalService_RecoverableStub> stub;

    butil::EndPoint point;
    auto res = butil::str2endpoint("127.0.0.1", 8000, &point);
    ASSERT_EQ(res, 0);

    stub = std::make_shared<starrocks::PInternalService_RecoverableStub>(point);

    auto st = stub->reset_channel();
    ASSERT_TRUE(st.ok());

    auto* closure = new starrocks::RefCountClosure<starrocks::ExecuteCommandResultPB>();
    ExecuteCommandRequestPB request;
    stub->execute_command(&closure->cntl, &request, &closure->result, closure);
}

TEST_F(PInternalService_RecoverableStubTest, tablet_writer_add_chunks_via_http) {
    std::shared_ptr<starrocks::PInternalService_RecoverableStub> stub;

    butil::EndPoint point;
    auto res = butil::str2endpoint("127.0.0.1", 8000, &point);
    ASSERT_EQ(res, 0);

    stub = std::make_shared<starrocks::PInternalService_RecoverableStub>(point);

    auto st = stub->reset_channel();
    ASSERT_TRUE(st.ok());

    auto* closure = new starrocks::RefCountClosure<starrocks::PTabletWriterAddBatchResult>();
    stub->tablet_writer_add_chunks_via_http(&closure->cntl, nullptr, &closure->result, closure);

    auto* closure1 = new starrocks::RefCountClosure<starrocks::PTabletWriterAddBatchResult>();
    stub->tablet_writer_add_chunk_via_http(&closure1->cntl, nullptr, &closure1->result, closure1);

    auto* closure2 = new starrocks::RefCountClosure<starrocks::PTabletWriterAddBatchResult>();
    stub->tablet_writer_add_chunk(&closure2->cntl, nullptr, &closure2->result, closure2);
}

TEST_F(PInternalService_RecoverableStubTest, test_load_diagnose) {
    std::shared_ptr<starrocks::PInternalService_RecoverableStub> stub;

    butil::EndPoint point;
    auto res = butil::str2endpoint("127.0.0.1", 8000, &point);
    ASSERT_EQ(res, 0);

    stub = std::make_shared<starrocks::PInternalService_RecoverableStub>(point);

    auto st = stub->reset_channel();
    ASSERT_TRUE(st.ok());

    PLoadDiagnoseRequest request;
    auto* closure = new starrocks::RefCountClosure<starrocks::PLoadDiagnoseResult>();
    stub->load_diagnose(&closure->cntl, &request, &closure->result, closure);
}

TEST_F(PInternalService_RecoverableStubTest, test_get_load_replica_status) {
    std::shared_ptr<starrocks::PInternalService_RecoverableStub> stub;

    butil::EndPoint point;
    auto res = butil::str2endpoint("127.0.0.1", 8000, &point);
    ASSERT_EQ(res, 0);

    stub = std::make_shared<starrocks::PInternalService_RecoverableStub>(point);

    auto st = stub->reset_channel();
    ASSERT_TRUE(st.ok());

    PLoadReplicaStatusRequest request;
    auto* closure = new starrocks::RefCountClosure<starrocks::PLoadReplicaStatusResult>();
    stub->get_load_replica_status(&closure->cntl, &request, &closure->result, closure);
}

TEST_F(PInternalService_RecoverableStubTest, connection_load_guard) {
    auto load = std::make_shared<BrpcConnectionLoad>();
    ASSERT_EQ(0, load->num_in_flight_rpcs());
    ASSERT_EQ(0, load->num_in_flight_payload_bytes());

    auto first = load->reserve(1024);
    ASSERT_EQ(0, first.in_flight_before());
    ASSERT_EQ(1, load->num_in_flight_rpcs());
    ASSERT_EQ(1024, load->num_in_flight_payload_bytes());

    auto second = load->reserve(512);
    ASSERT_EQ(1, second.in_flight_before());
    ASSERT_EQ(2, load->num_in_flight_rpcs());
    ASSERT_EQ(1536, load->num_in_flight_payload_bytes());

    // Moving a guard transfers the reservation without releasing it.
    BrpcConnectionLoadGuard moved = std::move(second);
    ASSERT_EQ(2, load->num_in_flight_rpcs());

    moved.reset();
    ASSERT_EQ(1, load->num_in_flight_rpcs());
    ASSERT_EQ(1024, load->num_in_flight_payload_bytes());
    // reset() is idempotent.
    moved.reset();
    ASSERT_EQ(1, load->num_in_flight_rpcs());

    { BrpcConnectionLoadGuard scoped = std::move(first); }
    ASSERT_EQ(0, load->num_in_flight_rpcs());
    ASSERT_EQ(0, load->num_in_flight_payload_bytes());
}

namespace {
class RecordLoadClosure : public google::protobuf::Closure {
public:
    explicit RecordLoadClosure(const BrpcConnectionLoad* load) : _load(load) {}
    void Run() override { in_flight_when_run = _load->num_in_flight_rpcs(); }

    int64_t in_flight_when_run = -1;

private:
    const BrpcConnectionLoad* _load;
};
} // namespace

TEST_F(PInternalService_RecoverableStubTest, in_flight_closure_releases_before_done) {
    auto load = std::make_shared<BrpcConnectionLoad>();
    RecordLoadClosure done(load.get());
    auto* closure = new BrpcInFlightClosure(load->reserve(100), &done);
    ASSERT_EQ(1, load->num_in_flight_rpcs());
    closure->Run(); // deletes itself
    ASSERT_EQ(0, done.in_flight_when_run);
    ASSERT_EQ(0, load->num_in_flight_payload_bytes());
}

TEST_F(PInternalService_RecoverableStubTest, connection_load_registry) {
    const std::string saved_connection_type = config::brpc_connection_type;
    const int32_t saved_max_connections = config::brpc_max_connections_per_server;
    DeferOp restore([&] {
        config::brpc_connection_type = saved_connection_type;
        config::brpc_max_connections_per_server = saved_max_connections;
    });

    butil::EndPoint point;
    ASSERT_EQ(0, butil::str2endpoint("127.0.0.1", 18000, &point));

    // Pooled and short connections: no accounting, every caller gets a private instance.
    // Short connections: no accounting, every caller gets a private instance.
    config::brpc_connection_type = "short";
    ASSERT_FALSE(brpc_connection_load_accounting_enabled());
    ASSERT_NE(get_brpc_connection_load(point, "", 0), get_brpc_connection_load(point, "", 0));

    // Single and pooled connections are accounted whatever the number of connections per server, including the
    // default of 1.
    for (const char* connection_type : {"pooled", "single"}) {
        config::brpc_connection_type = connection_type;
        config::brpc_max_connections_per_server = 1;
        ASSERT_TRUE(brpc_connection_load_accounting_enabled());
        config::brpc_max_connections_per_server = 2;
        ASSERT_TRUE(brpc_connection_load_accounting_enabled());
    }
    auto load = get_brpc_connection_load(point, "", 0);
    // Stubs that map to the same connection share one accounting state.
    ASSERT_EQ(load, get_brpc_connection_load(point, "", 0));
    // Different seed, protocol, or endpoint means a different connection.
    ASSERT_NE(load, get_brpc_connection_load(point, "", 1));
    ASSERT_NE(load, get_brpc_connection_load(point, "http", 0));
    butil::EndPoint other_point;
    ASSERT_EQ(0, butil::str2endpoint("127.0.0.1", 18001, &other_point));
    ASSERT_NE(load, get_brpc_connection_load(other_point, "", 0));

    // A stub recreated for the same connection sees RPCs still in flight through the old one.
    auto old_stub = std::make_shared<PInternalService_RecoverableStub>(point, "", 7);
    auto reservation = get_brpc_connection_load(point, "", 7)->reserve(64);
    auto new_stub = std::make_shared<PInternalService_RecoverableStub>(point, "", 7);
    ASSERT_EQ(1, old_stub->num_in_flight_rpcs());
    ASSERT_EQ(1, new_stub->num_in_flight_rpcs());
    ASSERT_EQ(64, new_stub->num_in_flight_payload_bytes());
    reservation.reset();
    ASSERT_EQ(0, new_stub->num_in_flight_rpcs());
}
