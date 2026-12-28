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

#include "util/internal_service_recoverable_stub.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <gtest/gtest.h>

#include <chrono>

#include "util/countdown_latch.h"
#include "util/defer_op.h"
#include "util/ref_count_closure.h"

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

namespace {

// Records how a runtime filter arrives.
class RecordingInternalService : public PInternalService {
public:
    void transmit_runtime_filter(google::protobuf::RpcController* controller,
                                 const PTransmitRuntimeFilterParams* request, PTransmitRuntimeFilterResult* response,
                                 google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        content_type = static_cast<brpc::Controller*>(controller)->http_request().content_type();
        params = *request;
        received.count_down();
    }

    std::string content_type;
    PTransmitRuntimeFilterParams params;
    CountDownLatch received{1};
};

} // namespace

// A filter sent via the http stub must go as protobuf: brpc's default is JSON, which encodes the filter in base64 and
// is slow enough for a big filter to run into the rpc timeout.
TEST_F(PInternalService_RecoverableStubTest, http_stub_sends_protobuf) {
    RecordingInternalService service;
    brpc::Server server;
    brpc::ServerOptions options;
    options.num_threads = 2;
    ASSERT_EQ(0, server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE));
    ASSERT_EQ(0, server.Start(0, &options));
    DeferOp cleanup([&] {
        server.Stop(0);
        server.Join();
    });

    butil::EndPoint point;
    ASSERT_EQ(0, butil::str2endpoint("127.0.0.1", server.listen_address().port, &point));

    auto stub = std::make_shared<starrocks::PInternalService_RecoverableStub>(point, "http");
    ASSERT_TRUE(stub->reset_channel().ok());

    PTransmitRuntimeFilterParams request;
    request.set_filter_id(7);
    std::string data(1024, '\0');
    for (size_t i = 0; i < data.size(); i++) {
        data[i] = static_cast<char>(i);
    }
    request.set_data(data);

    CountDownLatch done_latch(1);
    auto* done = google::protobuf::NewCallback(&done_latch, &CountDownLatch::count_down);
    brpc::Controller cntl;
    cntl.set_timeout_ms(10000);
    PTransmitRuntimeFilterResult response;
    stub->transmit_runtime_filter(&cntl, &request, &response, done);

    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(20)));
    ASSERT_TRUE(done_latch.wait_for(std::chrono::seconds(20)));
    EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_EQ("application/proto", service.content_type);
    EXPECT_EQ(7, service.params.filter_id());
    EXPECT_EQ(data, service.params.data());
}
