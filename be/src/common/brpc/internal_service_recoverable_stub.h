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

#pragma once

#include "base/brpc/recoverable_closure.h"
#include "base/status.h"
#include "common/brpc/brpc_connection_load.h"
#include "gen_cpp/internal_service.pb.h"

namespace starrocks {

class PInternalService_RecoverableStub : public PInternalService_Stub,
                                         public std::enable_shared_from_this<PInternalService_RecoverableStub> {
public:
    using RecoverableClosureType = RecoverableClosure<PInternalService_RecoverableStub>;

    class RpcInFlightGuard {
    public:
        RpcInFlightGuard() = default;
        ~RpcInFlightGuard();

        RpcInFlightGuard(RpcInFlightGuard&& other) noexcept;
        RpcInFlightGuard& operator=(RpcInFlightGuard&& other) noexcept;

        RpcInFlightGuard(const RpcInFlightGuard&) = delete;
        RpcInFlightGuard& operator=(const RpcInFlightGuard&) = delete;

        PInternalService_RecoverableStub* stub() const { return _stub.get(); }
        int64_t in_flight_before() const { return _load_guard.in_flight_before(); }
        void reset();

    private:
        friend class PInternalService_RecoverableStub;

        explicit RpcInFlightGuard(std::shared_ptr<PInternalService_RecoverableStub> stub, int64_t payload_bytes);

        std::shared_ptr<PInternalService_RecoverableStub> _stub;
        BrpcConnectionLoadGuard _load_guard;
    };

    PInternalService_RecoverableStub(const butil::EndPoint& endpoint, std::string protocol = "",
                                     int64_t connection_group_seed = 0);
    ~PInternalService_RecoverableStub() override;

    Status reset_channel(int64_t next_connection_group = 0);

    // Resets the channel if its connection has failed. BRPC health-checks a failed connection in the background
    // until the channel is destroyed. Returns whether the channel was replaced.
    bool reset_channel_if_failed();

    std::shared_ptr<starrocks::PInternalService_Stub> stub() const {
        std::shared_lock l(_mutex);
        return _stub;
    }

    int64_t connection_group() const { return _connection_group.load(); }
    int64_t num_in_flight_rpcs() const;
    int64_t num_in_flight_payload_bytes() const;
    const butil::EndPoint& endpoint() const { return _endpoint; }

    RpcInFlightGuard reserve_rpc(int64_t payload_bytes = 0);

    using PInternalService_Stub::transmit_chunk;
    void transmit_chunk(RpcInFlightGuard reservation, ::google::protobuf::RpcController* controller,
                        const ::starrocks::PTransmitChunkParams* request, ::starrocks::PTransmitChunkResult* response,
                        ::google::protobuf::Closure* done);

private:
    std::shared_ptr<starrocks::PInternalService_Stub> _stub;
    std::shared_ptr<BrpcConnectionLoad> _connection_load;
    const butil::EndPoint _endpoint;
    std::atomic<int64_t> _connection_group = 0;
    // Distinguishes stubs that share the same endpoint.
    const int64_t _connection_group_seed = 0;
    mutable std::shared_mutex _mutex;
    std::string _protocol;

    GOOGLE_DISALLOW_EVIL_CONSTRUCTORS(PInternalService_RecoverableStub);
};

} // namespace starrocks
