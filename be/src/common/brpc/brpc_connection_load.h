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

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "base/brpc/brpc.h"

namespace google::protobuf {
class Message;
class RpcController;
} // namespace google::protobuf

namespace starrocks {

// Accounts the RPCs in flight through each stub. In `single` mode, a stub owns one long-lived connection
// (brpc_max_connections_per_server of them per peer) that RPCs from all queries and loads share, so the numbers are
// the load on that connection. In `pooled` mode, each RPC borrows a connection of the stub's pool for itself, so the
// numbers are the load the stub puts on the peer rather than RPCs queued on one connection. `short` mode opens a new
// connection per RPC and skips the accounting.
bool brpc_connection_load_accounting_enabled();

class BrpcConnectionLoad;

// Counts one RPC (and its payload bytes) as in flight on a connection until it is reset or destroyed.
class BrpcConnectionLoadGuard {
public:
    BrpcConnectionLoadGuard() = default;
    ~BrpcConnectionLoadGuard();

    BrpcConnectionLoadGuard(BrpcConnectionLoadGuard&& other) noexcept;
    BrpcConnectionLoadGuard& operator=(BrpcConnectionLoadGuard&& other) noexcept;

    BrpcConnectionLoadGuard(const BrpcConnectionLoadGuard&) = delete;
    BrpcConnectionLoadGuard& operator=(const BrpcConnectionLoadGuard&) = delete;

    // Number of RPCs that were already in flight on the connection when this one was counted.
    int64_t in_flight_before() const { return _in_flight_before; }
    void reset();

private:
    friend class BrpcConnectionLoad;

    BrpcConnectionLoadGuard(std::shared_ptr<BrpcConnectionLoad> load, int64_t payload_bytes);

    std::shared_ptr<BrpcConnectionLoad> _load;
    int64_t _in_flight_before{0};
    int64_t _payload_bytes{0};
};

// In-flight RPCs and payload bytes on one single connection. An RPC counts as in flight from the moment it is issued
// until its response (or failure) is delivered, so this also covers time spent on the server side.
class BrpcConnectionLoad : public std::enable_shared_from_this<BrpcConnectionLoad> {
public:
    BrpcConnectionLoadGuard reserve(int64_t payload_bytes) {
        return BrpcConnectionLoadGuard(shared_from_this(), payload_bytes);
    }

    int64_t num_in_flight_rpcs() const { return _num_in_flight_rpcs.load(std::memory_order_relaxed); }
    int64_t num_in_flight_payload_bytes() const { return _in_flight_payload_bytes.load(std::memory_order_relaxed); }

private:
    friend class BrpcConnectionLoadGuard;

    std::atomic<int64_t> _num_in_flight_rpcs{0};
    std::atomic<int64_t> _in_flight_payload_bytes{0};
};

// Releases the accounting of an asynchronous RPC before running the caller's done closure.
class BrpcInFlightClosure final : public google::protobuf::Closure {
public:
    BrpcInFlightClosure(BrpcConnectionLoadGuard reservation, google::protobuf::Closure* done)
            : _reservation(std::move(reservation)), _done(done) {}

    void Run() override {
        _reservation.reset();
        _done->Run();
        delete this;
    }

private:
    BrpcConnectionLoadGuard _reservation;
    google::protobuf::Closure* _done;
};

// Returns the accounting state shared by all stubs that map to the same single connection, i.e. the same endpoint,
// protocol and connection group seed. This keeps the numbers right when a cached stub is evicted and recreated
// while RPCs issued through the old stub are still in flight. The registry only keeps weak references, so it does
// not extend the lifetime of any stub. When accounting is disabled, returns a private, unused instance.
std::shared_ptr<BrpcConnectionLoad> get_brpc_connection_load(const butil::EndPoint& endpoint,
                                                             const std::string& protocol,
                                                             int64_t connection_group_seed);

// Request size plus attachment size, saturated at INT64_MAX.
int64_t brpc_request_payload_bytes(const google::protobuf::Message* request,
                                   google::protobuf::RpcController* controller);

} // namespace starrocks
