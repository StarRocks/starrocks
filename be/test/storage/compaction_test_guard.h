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

#include <tuple>
#include <type_traits>
#include <utility>

namespace starrocks {

// Declare as the first fixture member so that the engine and its tasks are
// torn down before the process-wide settings are restored, even on ASSERT_*.
template <auto&... Settings>
class CompactionTestGuard {
public:
    CompactionTestGuard() : _saved(Settings...) {}
    ~CompactionTestGuard() { std::tie(Settings...) = std::move(_saved); }

    CompactionTestGuard(const CompactionTestGuard&) = delete;
    CompactionTestGuard& operator=(const CompactionTestGuard&) = delete;

private:
    std::tuple<std::decay_t<decltype(Settings)>...> _saved;
};

} // namespace starrocks
