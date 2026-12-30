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

#include <rapidjson/document.h>
#include <rapidjson/prettywriter.h>
#include <rapidjson/rapidjson.h>
#include <rapidjson/stringbuffer.h>

#include <functional>
#include <mutex>
#include <unordered_map>

#include "platform/http/http_handler.h"

namespace starrocks {

class DataCacheHitRateCounter;
class LocalDiskCacheEngine;
class LocalMemCacheEngine;

// TODO: support mem metrics
class DataCacheAction : public HttpHandler {
public:
    explicit DataCacheAction(LocalDiskCacheEngine* disk_cache, LocalMemCacheEngine* mem_cache)
            : _disk_cache(disk_cache), _mem_cache(mem_cache) {}
    ~DataCacheAction() override = default;

    void handle(HttpRequest* req) override;

    RequiredPrivilege required_privilege() const override { return RequiredPrivilege::OPERATE; }

private:
    const DataCacheHitRateCounter* _hit_rate_counter() const;
    bool _check_request(HttpRequest* req);
    void _handle(HttpRequest* req, const std::function<void(rapidjson::Document& root)>& func);
    void _handle_stat(HttpRequest* req);
    void _handle_app_stat(HttpRequest* req);
    void _handle_error(HttpRequest* req, const std::string& error_msg);
    static double _calc_rate(size_t total, size_t count);

    LocalDiskCacheEngine* _disk_cache;
    LocalMemCacheEngine* _mem_cache;
#ifdef BE_TEST
    const DataCacheHitRateCounter* _hit_rate_counter_for_test = nullptr;
#endif
};

} // namespace starrocks
