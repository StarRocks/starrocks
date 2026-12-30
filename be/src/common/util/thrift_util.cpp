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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/util/thrift_util.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "common/util/thrift_util.h"

#include <thrift/Thrift.h>
#include <thrift/concurrency/ThreadManager.h>
#include <thrift/server/TNonblockingServer.h>
#include <thrift/transport/TServerSocket.h>
#include <thrift/transport/TSocket.h>

#include "base/auth/credential_mask.h"
#include "base/time/monotime.h"
#include "common/config_thrift_server_fwd.h"
#include "common/util/thrift_server.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/QueryPlanExtra_types.h"
#include "gen_cpp/Types_types.h"

// TCompactProtocol requires some #defines to work right.  They also define UNLIKLEY
// so we need to undef this.
// TODO: is there a better include to use?
#ifdef UNLIKELY
#undef UNLIKELY
#endif
#define SIGNED_RIGHT_SHIFT_IS 1
#define ARITHMETIC_RIGHT_SHIFT 1
#include <thrift/protocol/TCompactProtocol.h>

namespace starrocks {

namespace {

void redact_plan_credentials(TPlanNode& node) {
    if (!node.__isset.ai_project_node) {
        return;
    }
    for (auto& [id, provider] : node.ai_project_node.ai_provider_mapping) {
        auto key = provider.params.find("api_key");
        if (key != provider.params.end()) {
            key->second = std::string(kCredentialMask);
        }
    }
}

void redact_plan_credentials(TPlanFragment& fragment) {
    for (auto& node : fragment.plan.nodes) {
        redact_plan_credentials(node);
    }
    if (fragment.__isset.output_sink && fragment.output_sink.__isset.paimon_table_sink) {
        // Only the diagnostic copy reaches here. Besides credentials, paths/options/schema may
        // themselves contain tokens; do not attempt to recognize individual sensitive keys.
        auto& sink = fragment.output_sink.paimon_table_sink;
        sink.__set_cloud_configuration(TCloudConfiguration{});
        sink.__set_options({});
        sink.__set_schema_json(std::string(kCredentialMask));
        sink.__set_location(std::string(kCredentialMask));
        sink.__set_table_identity(std::string(kCredentialMask));
        sink.__set_static_partition({});
        sink.__set_commit_user(std::string(kCredentialMask));
        sink.__set_operation_id(std::string(kCredentialMask));
    }
    if (fragment.__isset.output_sink && fragment.output_sink.__isset.delta_lake_table_sink) {
        // The cloud configuration carries the storage credentials of the Delta Lake table.
        fragment.output_sink.delta_lake_table_sink.__set_cloud_configuration(TCloudConfiguration{});
    }
}

} // namespace

std::string thrift_plan_debug_string(const TPlanNode& node) {
    auto copy = node;
    redact_plan_credentials(copy);
    return apache::thrift::ThriftDebugString(copy);
}

std::string thrift_plan_debug_string(const TPlanFragment& fragment) {
    auto copy = fragment;
    redact_plan_credentials(copy);
    return apache::thrift::ThriftDebugString(copy);
}

std::string thrift_plan_debug_string(const TExecPlanFragmentParams& request) {
    auto copy = request;
    redact_plan_credentials(copy.fragment);
    return apache::thrift::ThriftDebugString(copy);
}

std::string thrift_plan_debug_string(const TQueryPlanInfo& info) {
    auto copy = info;
    redact_plan_credentials(copy.plan_fragment);
    return apache::thrift::ThriftDebugString(copy);
}

std::shared_ptr<apache::thrift::TConfiguration> create_thrift_configuration() {
    return std::make_shared<apache::thrift::TConfiguration>(
            config::thrift_max_message_size, config::thrift_max_frame_size, config::thrift_max_recursion_depth);
}

ThriftSerializer::ThriftSerializer(bool compact, int initial_buffer_size)
        : _mem_buffer(
                  new apache::thrift::transport::TMemoryBuffer(initial_buffer_size, create_thrift_configuration())) {
    if (compact) {
        apache::thrift::protocol::TCompactProtocolFactoryT<apache::thrift::transport::TMemoryBuffer> factory;
        _protocol = factory.getProtocol(_mem_buffer);
    } else {
        apache::thrift::protocol::TBinaryProtocolFactoryT<apache::thrift::transport::TMemoryBuffer> factory;
        _protocol = factory.getProtocol(_mem_buffer);
    }
}

std::shared_ptr<apache::thrift::protocol::TProtocol> create_deserialize_protocol(
        const std::shared_ptr<apache::thrift::transport::TMemoryBuffer>& mem, TProtocolType type) {
    if (type == TProtocolType::COMPACT) {
        apache::thrift::protocol::TCompactProtocolFactoryT<apache::thrift::transport::TMemoryBuffer> tproto_factory;
        return tproto_factory.getProtocol(mem);
    } else if (type == TProtocolType::JSON) {
        apache::thrift::protocol::TJSONProtocolFactory tproto_factory;
        return tproto_factory.getProtocol(mem);
    } else {
        apache::thrift::protocol::TBinaryProtocolFactoryT<apache::thrift::transport::TMemoryBuffer> tproto_factory;
        return tproto_factory.getProtocol(mem);
    }
}

// Comparator for THostPorts. Thrift declares this (in gen-cpp/Types_types.h) but
// never defines it.
bool TNetworkAddress::operator<(const TNetworkAddress& that) const {
    if (this->hostname < that.hostname) {
        return true;
    } else if ((this->hostname == that.hostname) && (this->port < that.port)) {
        return true;
    }

    return false;
};

static void thrift_output_function(const char* output) {
    VLOG_QUERY << output;
}

void init_thrift_logging() {
    apache::thrift::TOutput::instance().setOutputFunction(thrift_output_function);
}

Status wait_for_local_server(const ThriftServer& server, int num_retries, int retry_interval_ms) {
    return wait_for_server("localhost", server.port(), num_retries, retry_interval_ms);
}

Status wait_for_server(const std::string& host, int port, int num_retries, int retry_interval_ms) {
    int retry_count = 0;

    while (retry_count < num_retries) {
        try {
            apache::thrift::transport::TSocket socket(host, port);
            // Timeout is in ms
            socket.setConnTimeout(500);
            socket.open();
            socket.close();
            return Status::OK();
        } catch (apache::thrift::transport::TTransportException& e) {
            VLOG_QUERY << "Connection failed: " << e.what();
        }

        ++retry_count;
        VLOG_QUERY << "Waiting " << retry_interval_ms << "ms for Thrift server at " << host << ":" << port
                   << " to come up, failed attempt " << retry_count << " of " << num_retries;
        SleepFor(MonoDelta::FromMilliseconds(retry_interval_ms));
    }

    return Status::InternalError("Server did not come up");
}

void t_network_address_to_string(const TNetworkAddress& address, std::string* out) {
    std::stringstream ss;
    ss << address;
    *out = ss.str();
}

bool t_network_address_comparator(const TNetworkAddress& a, const TNetworkAddress& b) {
    int cmp = a.hostname.compare(b.hostname);

    if (cmp < 0) {
        return true;
    }

    if (cmp == 0) {
        return a.port < b.port;
    }

    return false;
}

void thrift_from_json_string(::apache::thrift::TBase* base, const std::string& json_val) {
    using namespace apache::thrift::transport;
    using namespace apache::thrift::protocol;
    auto* buffer = new TMemoryBuffer((uint8_t*)json_val.c_str(), (uint32_t)json_val.size());
    std::shared_ptr<TTransport> trans(buffer);
    TJSONProtocol protocol(trans);
    base->read(&protocol);
}

std::string thrift_to_json_string(const ::apache::thrift::TBase* base) {
    using namespace apache::thrift::transport;
    using namespace apache::thrift::protocol;
    auto* buffer = new TMemoryBuffer();
    std::shared_ptr<TTransport> trans(buffer);
    TJSONProtocol protocol(trans);
    base->write(&protocol);
    return buffer->getBufferAsString();
}

} // namespace starrocks
