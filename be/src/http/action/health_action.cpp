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
//   https://github.com/apache/incubator-doris/blob/master/be/src/http/action/health_action.cpp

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

#include "http/action/health_action.h"

#include <sstream>
#include <string>

#include "common/config_http_fwd.h"
#include "common/tracer.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_headers.h"
#include "platform/http/http_request.h"
#include "platform/http/http_status.h"

namespace starrocks {

const static std::string HEADER_JSON = "application/json";

HealthAction::HealthAction(ExecEnv* exec_env) : _exec_env(exec_env) {}

// Has no effect when config::enable_http_auth is off: verify_http_auth() then lets every
// request through, so /api/health is anonymous whatever allow_anonymous_health_probe says.
bool HealthAction::need_auth() const {
    return !config::allow_anonymous_health_probe;
}

void HealthAction::handle(HttpRequest* req) {
    auto scoped_span = trace::Scope(Tracer::Instance().start_trace("http_handle_health"));
    std::stringstream ss;
    ss << "{";
    ss << R"("status": "OK",)";
    ss << R"("msg": "To Be Added")";
    ss << "}";
    std::string result = ss.str();

    req->add_output_header(HttpHeaders::CONTENT_TYPE, HEADER_JSON.c_str());
    HttpChannel::send_reply(req, HttpStatus::OK, result);
#if 0
    HttpResponse response(HttpStatus::OK, HEADER_JSON, &result);
    channel->send_response(response);
#endif
}

} // end namespace starrocks
