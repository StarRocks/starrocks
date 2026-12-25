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

#include <hs/hs.h>

namespace starrocks {

// The target platform to compile a Hyperscan database for when it is scanned once per row: the host CPU, but without
// its SIMD features. For AVX2 or AVX-512, Vectorscan may pick its fat Teddy literal matcher, which costs more per call
// than the scan of a short value: `char1\d+` over values like "char123" takes about 64 ns a row against 38 ns
// without those features. Only the choice of engines changes: the scan still runs the code for the host CPU.
inline const hs_platform_info_t* hs_per_row_platform() {
    static const hs_platform_info_t platform = [] {
        hs_platform_info_t info{};
        hs_populate_platform(&info);
        info.cpu_features = 0;
        return info;
    }();
    return &platform;
}

} // namespace starrocks
