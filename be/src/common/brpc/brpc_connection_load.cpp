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

#include "common/brpc/brpc_connection_load.h"

#include <google/protobuf/message.h>

#include <utility>

namespace starrocks {

BrpcConnectionLoadGuard::BrpcConnectionLoadGuard(std::shared_ptr<BrpcConnectionLoad> load, int64_t payload_bytes)
        : _load(std::move(load)),
          _in_flight_before(_load->_num_in_flight_rpcs.fetch_add(1, std::memory_order_relaxed)),
          _payload_bytes(payload_bytes) {
    _load->_in_flight_payload_bytes.fetch_add(_payload_bytes, std::memory_order_relaxed);
}

BrpcConnectionLoadGuard::~BrpcConnectionLoadGuard() {
    reset();
}

BrpcConnectionLoadGuard::BrpcConnectionLoadGuard(BrpcConnectionLoadGuard&& other) noexcept
        : _load(std::move(other._load)),
          _in_flight_before(other._in_flight_before),
          _payload_bytes(other._payload_bytes) {}

BrpcConnectionLoadGuard& BrpcConnectionLoadGuard::operator=(BrpcConnectionLoadGuard&& other) noexcept {
    if (this != &other) {
        reset();
        _load = std::move(other._load);
        _in_flight_before = other._in_flight_before;
        _payload_bytes = other._payload_bytes;
    }
    return *this;
}

void BrpcConnectionLoadGuard::reset() {
    if (_load != nullptr) {
        _load->_num_in_flight_rpcs.fetch_sub(1, std::memory_order_relaxed);
        _load->_in_flight_payload_bytes.fetch_sub(_payload_bytes, std::memory_order_relaxed);
        _load.reset();
    }
}

int64_t brpc_request_payload_bytes(const google::protobuf::Message* request,
                                   google::protobuf::RpcController* controller) {
    const size_t request_bytes = request != nullptr ? request->ByteSizeLong() : 0;
    const size_t attachment_bytes =
            controller != nullptr ? static_cast<brpc::Controller*>(controller)->request_attachment().size() : 0;
    return static_cast<int64_t>(request_bytes + attachment_bytes);
}

} // namespace starrocks
