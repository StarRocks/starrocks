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

#include "runtime/memory/roaring_hook.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <roaring/roaring.hh>
#include <vector>

#include "runtime/memory/mem_hook_allocator.h"

namespace starrocks {

TEST(RoaringHookTest, RunPayloadAllocationFailure) {
    roaring::Roaring source;
    source.addRange(0, 1024);
    ASSERT_TRUE(source.runOptimize());
    std::vector<char> data(source.getSizeInBytes());
    source.write(data.data());
    ASSERT_EQ(source, roaring::Roaring::readSafe(data.data(), data.size()));

    struct FailRunPayload : MemHookAllocator {
        bool failed = false;
        void* alloc(size_t size) override {
            if (size == sizeof(roaring::internal::rle16_t)) {
                failed = true;
                return nullptr;
            }
            return MemHookAllocator::alloc(size);
        }
    };

    // CRoaring's hook is process-wide. Install it only in the child.
    ASSERT_EXIT(
            {
                init_roaring_hook();
                FailRunPayload allocator;
                ThreadLocalRoaringAllocatorSetter scoped(&allocator);
                auto* result = roaring::api::roaring_bitmap_portable_deserialize_safe(data.data(), data.size());
                std::_Exit(allocator.failed && result == nullptr ? EXIT_SUCCESS : EXIT_FAILURE);
            },
            ::testing::ExitedWithCode(EXIT_SUCCESS), "");
}

} // namespace starrocks
