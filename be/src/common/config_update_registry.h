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

#include <functional>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include "common/status.h"

namespace starrocks {

class ConfigUpdateRegistry {
public:
    using Callback = std::function<Status()>;

    static ConfigUpdateRegistry* instance();

    void register_callback(const std::string& name, Callback callback);
    Status update_config(const std::string& name, const std::string& value);

    void set_ready();
    void TEST_reset();

private:
    ConfigUpdateRegistry() = default;

    std::shared_mutex _mutex;
    // Serializes update_config(), callback and rollback included.
    std::mutex _update_mutex;
    bool _ready = false;
    std::unordered_map<std::string, Callback> _callbacks;
};

} // namespace starrocks
