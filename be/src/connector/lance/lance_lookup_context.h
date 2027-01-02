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

#include <cstdint>
#include <functional>
#include <utility>
#include <vector>

#include "base/statusor.h"
#include "column/vectorized_fwd.h"
#include "compute_env/query/global_late_materialization_context.h"

namespace starrocks {
class RuntimeState;
class SlotDescriptor;

// A scan publishes one immutable callback per query and scan node. Keeping it
// independent of the FFI lets the lookup pipeline build without the Lance SDK.
struct LanceLookupContext final : public GlobalLateMaterilizationContext {
    using Take = std::function<StatusOr<ChunkPtr>(RuntimeState*, const std::vector<uint64_t>&,
                                                  const std::vector<SlotDescriptor*>&)>;
    explicit LanceLookupContext(Take callback) : take(std::move(callback)) {}
    const Take take;
};
} // namespace starrocks
