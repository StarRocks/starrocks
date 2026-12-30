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
//   https://github.com/apache/incubator-doris/blob/master/be/src/http/utils.cpp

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

#include "http/utils.h"

// Google style keys the include categories on the .h suffix, so clang-format sorts
// <fmt/format.h> in with the C system headers. The project order puts third-party
// after them, which the formatter will not produce on its own.
// clang-format off
#include <fcntl.h>
#include <sys/stat.h>

#include <fmt/format.h>
// clang-format on

#include "base/path/path_util.h"
#include "base/string/string_parser.hpp"
#include "common/logging.h"
#include "common/status.h"
#include "fs/fs.h"
#include "gen_cpp/FrontendService_types.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_headers.h"
#include "platform/http/http_request.h"

namespace starrocks {

// Do a simple decision, only deal a few type
std::string get_content_type(const std::string& file_name) {
    std::string file_ext = path_util::file_extension(file_name);
    if (file_ext == std::string(".html") || file_ext == std::string(".htm")) {
        return {"text/html; charset=utf-8"};
    } else if (file_ext == std::string(".js")) {
        return {"application/javascript; charset=utf-8"};
    } else if (file_ext == std::string(".css")) {
        return {"text/css; charset=utf-8"};
    } else if (file_ext == std::string(".txt")) {
        return {"text/plain; charset=utf-8"};
    } else if (file_ext == std::string(".png")) {
        return {"image/png"};
    } else if (file_ext == std::string(".ico")) {
        return {"image/x-icon"};
    } else {
        return "text/plain; charset=utf-8";
    }
    return "";
}

void do_file_response(const std::string& file_path, HttpRequest* req) {
    if (file_path.find("..") != std::string::npos) {
        LOG(WARNING) << "Not allowed to read relative path: " << file_path;
        HttpChannel::send_error(req, HttpStatus::FORBIDDEN);
        return;
    }

    // read file content and send response
    int fd = open(file_path.c_str(), O_RDONLY);
    if (fd < 0) {
        LOG(WARNING) << "Failed to open file: " << file_path;
        HttpChannel::send_error(req, HttpStatus::NOT_FOUND);
        return;
    }
    struct stat st;
    auto res = fstat(fd, &st);
    if (res < 0) {
        close(fd);
        LOG(WARNING) << "Failed to open file: " << file_path;
        HttpChannel::send_error(req, HttpStatus::NOT_FOUND);
        return;
    }

    int64_t file_size = st.st_size;

    // TODO(lingbin): process "IF_MODIFIED_SINCE" header
    // TODO(lingbin): process "RANGE" header
    const std::string& range_header = req->header(HttpHeaders::RANGE);
    if (!range_header.empty()) {
        // analyse range header
    }

    req->add_output_header(HttpHeaders::CONTENT_TYPE, get_content_type(file_path).c_str());

    if (req->method() == HttpMethod::HEAD) {
        close(fd);
        req->add_output_header(HttpHeaders::CONTENT_LENGTH, std::to_string(file_size).c_str());
        HttpChannel::send_reply(req);
        return;
    }

    HttpChannel::send_file(req, fd, 0, file_size);
}

void do_dir_response(const std::string& dir_path, HttpRequest* req) {
    std::vector<std::string> files;
    Status status = FileSystem::Default()->get_children(dir_path, &files);
    if (!status.ok()) {
        LOG(WARNING) << "Failed to scan dir. dir=" << dir_path;
        HttpChannel::send_error(req, HttpStatus::INTERNAL_SERVER_ERROR);
    }

    const std::string FILE_DELIMETER_IN_DIR_RESPONSE = "\n";
    const std::string FILE_NAME_SIZE_DELIMETER = "|";

    // Get 'type' parameter
    const std::string& type = req->param("type");

    std::stringstream result;
    for (const std::string& file_name : files) {
        std::string file_path = dir_path + "/" + file_name;

        if (type == "V2") {
            int64_t file_size = -1;
            auto st = FileSystem::Default()->get_file_size(file_path);
            if (st.ok()) {
                file_size = st.value();
            } else {
                LOG(WARNING) << "Failed to get file size. file=" << file_name;
                HttpChannel::send_error(req, HttpStatus::INTERNAL_SERVER_ERROR);
                return;
            }
            result << file_name << FILE_NAME_SIZE_DELIMETER << file_size << FILE_DELIMETER_IN_DIR_RESPONSE;
        } else if (type.empty()) {
            result << file_name << FILE_DELIMETER_IN_DIR_RESPONSE;
        } else {
            LOG(WARNING) << "unknown type \"" + type + "\".";
            HttpChannel::send_error(req, HttpStatus::INTERNAL_SERVER_ERROR);
            return;
        }
    }

    HttpChannel::send_reply(req, result.str());
}

Status parse_int64_param(const std::string& name, const std::string& value, int64_t* result, int64_t min, int64_t max) {
    StringParser::ParseResult parse_result = StringParser::PARSE_SUCCESS;
    int64_t parsed = StringParser::string_to_int<int64_t>(value.data(), value.length(), &parse_result);
    if (parse_result == StringParser::PARSE_FAILURE) {
        return Status::InvalidArgument(fmt::format("Invalid parameter {}. The value must be an integer", name));
    }
    if (parse_result != StringParser::PARSE_SUCCESS || parsed < min || parsed > max) {
        return Status::InvalidArgument(
                fmt::format("Invalid parameter {}. The value must be between {} and {}", name, min, max));
    }
    *result = parsed;
    return Status::OK();
}

Status check_planned_as_flexible_partial_update(const TStreamLoadPutRequest& request,
                                                const TExecPlanFragmentParams& plan) {
    if (!request.__isset.flexible_partial_update || !request.flexible_partial_update) {
        return Status::OK();
    }
    if (plan.__isset.fragment && plan.fragment.__isset.output_sink) {
        const auto& sink = plan.fragment.output_sink;
        if (sink.__isset.olap_table_sink && sink.olap_table_sink.__isset.flexible_partial_update &&
            sink.olap_table_sink.flexible_partial_update) {
            return Status::OK();
        }
    }
    return Status::NotSupported(
            "the FE did not plan this load as a flexible partial update; set enable_flexible_partial_update to "
            "true only after every FE supports it");
}

} // namespace starrocks
