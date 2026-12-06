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
#include "common/brpc/brpc_connection_load.h"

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
    ASSERT_EQ(1, load->num_in_flight_rpcs());
    ASSERT_EQ(1024, load->num_in_flight_payload_bytes());

    auto second = load->reserve(512);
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

TEST_F(PInternalService_RecoverableStubTest, rpc_in_flight_guard) {
    butil::EndPoint point;
    ASSERT_EQ(0, butil::str2endpoint("127.0.0.1", 18000, &point));
    auto stub = std::make_shared<starrocks::PInternalService_RecoverableStub>(point);

    ASSERT_EQ(0, stub->num_in_flight_rpcs());
    ASSERT_EQ(0, stub->num_in_flight_payload_bytes());
    auto first = stub->reserve_rpc(1024);
    ASSERT_EQ(0, first.in_flight_before());
    ASSERT_EQ(0, first.in_flight_bytes_before());
    ASSERT_EQ(1, stub->num_in_flight_rpcs());
    ASSERT_EQ(1024, stub->num_in_flight_payload_bytes());

    auto second = stub->reserve_rpc(512);
    ASSERT_EQ(1, second.in_flight_before());
    ASSERT_EQ(1024, second.in_flight_bytes_before());
    ASSERT_EQ(2, stub->num_in_flight_rpcs());
    ASSERT_EQ(1536, stub->num_in_flight_payload_bytes());

    auto moved = std::move(second);
    ASSERT_EQ(nullptr, second.stub());
    ASSERT_EQ(stub.get(), moved.stub());
    ASSERT_EQ(2, stub->num_in_flight_rpcs());

    // Assigning over a reservation releases the one it held.
    moved = stub->reserve_rpc(256);
    ASSERT_EQ(2, stub->num_in_flight_rpcs());
    ASSERT_EQ(1280, stub->num_in_flight_payload_bytes());

    moved.reset();
    ASSERT_EQ(1, stub->num_in_flight_rpcs());
    ASSERT_EQ(1024, stub->num_in_flight_payload_bytes());
    first.reset();
    ASSERT_EQ(0, stub->num_in_flight_rpcs());
    ASSERT_EQ(0, stub->num_in_flight_payload_bytes());
}
