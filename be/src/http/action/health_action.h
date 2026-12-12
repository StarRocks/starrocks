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
//   https://github.com/apache/incubator-doris/blob/master/be/src/http/action/health_action.h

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

#pragma once

#include "platform/http/http_handler.h"

namespace starrocks {

class ExecEnv;

// Get BE health state from http API.
class HealthAction : public HttpHandler {
public:
    explicit HealthAction(ExecEnv* exec_env);

    ~HealthAction() override = default;

    void handle(HttpRequest* req) override;

    // Returns !config::allow_anonymous_health_probe, but the result only matters when
    // `config::enable_http_auth` is on. When it is off, no credential is checked whatever
    // this returns: the injected verifier (verify_http_auth) lets every request through,
    // so /api/health is always anonymous.
    // When `config::enable_http_auth` is on, /api/health requires a Basic identity
    // (AuthN-only: `required_privilege()` stays NONE) unless
    // `config::allow_anonymous_health_probe` lets orchestrators such as the kubelet probe
    // it without credentials.
    // Defined out-of-line in the .cpp so BE incremental-coverage attributes the line to a
    // be/src translation unit; a header-inline override is inlined into callers and not
    // counted.
    bool need_auth() const override;

private:
    [[maybe_unused]] ExecEnv* _exec_env;
};

} // end namespace starrocks
