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

#include <cstdint>
#include <limits>
#include <string>

#include "base/status.h"

namespace starrocks {

class HttpRequest;
class TExecPlanFragmentParams;
class TStreamLoadPutRequest;

void do_file_response(const std::string& dir_path, HttpRequest* req);

void do_dir_response(const std::string& dir_path, HttpRequest* req);

std::string get_content_type(const std::string& file_name);

// Parse an integer that came in as a request header or a query argument.
//
// std::stoll and friends cannot be used on these: they throw
// std::invalid_argument when the value is not a number and std::out_of_range
// when it does not fit the type. The value is supplied by the client and is
// handled inside a libevent callback that has no handler above it, so an
// escaping exception terminates the process instead of failing the one
// request. StringParser reports both conditions through a return code.
//
// min and max bound the accepted value, so a caller whose field is narrower
// than int64_t does not have to repeat the check and cannot silently truncate.
// A value that overflows int64_t is reported the same way as one that misses
// those bounds, since from the client's side it is the same mistake.
//
// The message names the parameter and the accepted range but never the rejected
// value. The status reaches a WARNING log on a load path that does not require
// authentication, so echoing the value there would let any client write bytes of
// its choosing into the log.
Status parse_int64_param(const std::string& name, const std::string& value, int64_t* result,
                         int64_t min = std::numeric_limits<int64_t>::min(),
                         int64_t max = std::numeric_limits<int64_t>::max());

// Refuses a load that asked for a flexible partial update when the FE did not plan it as one. An FE that does not
// know about flexible partial update ignores the flexible bit of the request and plans a plain partial update of the
// union of the columns, which would overwrite the columns a row omits with NULL. A flexible plan always marks its
// table sink.
Status check_planned_as_flexible_partial_update(const TStreamLoadPutRequest& request,
                                                const TExecPlanFragmentParams& plan);
} // namespace starrocks
