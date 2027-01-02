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

#include "base/string/byte_set.h"

#include <cstring>

namespace starrocks {

void ByteSet::finalize_lut() noexcept {
    std::memset(low_nibble_lut, 0, sizeof(low_nibble_lut));
    std::memset(high_nibble_lut, 0, sizeof(high_nibble_lut));
    exact_nibble_lut = true;

    uint16_t class_patterns[16] = {0};
    int num_classes = 0;

    for (int h = 0; h < 16; ++h) {
        const uint64_t word = bitmap[h >> 2];
        const int shift = (h & 3) * 16;
        const auto row = static_cast<uint16_t>((word >> shift) & 0xFFFFu);
        if (row == 0) {
            high_nibble_lut[h] = 0;
            continue;
        }
        int cls = -1;
        for (int k = 0; k < num_classes; ++k) {
            if (class_patterns[k] == row) {
                cls = k;
                break;
            }
        }
        if (cls < 0) {
            cls = num_classes++;
            class_patterns[cls] = row;
        }
        const int bit_index = (cls < 8) ? cls : 7;
        if (cls >= 8) {
            exact_nibble_lut = false;
        }
        const auto bit_mask = static_cast<uint8_t>(1u << bit_index);
        high_nibble_lut[h] = bit_mask;
        for (int l = 0; l < 16; ++l) {
            if ((row >> l) & 1u) {
                low_nibble_lut[l] |= bit_mask;
            }
        }
    }
}

ByteSet ByteSet::from_bytes(std::string_view bytes) noexcept {
    ByteSet set;
    for (char c : bytes) {
        set.add(static_cast<uint8_t>(c));
    }
    set.finalize_lut();
    return set;
}

} // namespace starrocks
