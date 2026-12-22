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
#include <optional>
#include <string>
#include <string_view>

#include "base/coding.h"
#include "common/statusor.h"
#include "fs/fs.h"
#include "storage/index/index_descriptor.h"

namespace starrocks {

// Trailer that VectorIndexFileWriter appends after the index bytes of a .vi. It is written last, so a .vi cut short
// anywhere ends without it. The index is parsed from offset 0 and the parse stops at the end of the index, so the
// footer is never read as index data, and a .vi with it loads in versions that predate it.
//
// 16 bytes, little-endian: content_length u64 | content_crc32c u32 | magic 4 bytes. The magic names both the format and
// its version: a later layout gets another magic, and a reader that does not know a magic treats the file as one
// without a footer. content_crc32c is the CRC-32C of the content; it is not verified yet.
struct VectorIndexFileFooter {
    static constexpr size_t kSize = 16;
    static constexpr std::string_view kMagic{"VIF1", 4};

    uint64_t content_length = 0;
    uint32_t content_crc32c = 0;

    std::string encode() const {
        std::string out(kSize, '\0');
        auto* p = reinterpret_cast<uint8_t*>(out.data());
        encode_fixed64_le(p, content_length);
        encode_fixed32_le(p + 8, content_crc32c);
        out.replace(12, kMagic.size(), kMagic);
        return out;
    }

    // `tail` is the last kSize bytes of a file; nullopt if they do not end with kMagic.
    static std::optional<VectorIndexFileFooter> decode(std::string_view tail) {
        if (tail.size() != kSize || tail.substr(12) != kMagic) {
            return std::nullopt;
        }
        const auto* p = reinterpret_cast<const uint8_t*>(tail.data());
        return VectorIndexFileFooter{.content_length = decode_fixed64_le(p),
                                     .content_crc32c = decode_fixed32_le(p + 8)};
    }
};

enum class VectorIndexFileState {
    // Ends with a footer whose content length matches the file size.
    kComplete,
    // Empty, shorter than a footer but not the empty-index mark, or ends with a footer whose content length does not
    // match the file size.
    kIncomplete,
    // Ends without a footer this version knows: written before the footer existed, or by a later version. Its
    // completeness cannot be told from the file, so it is loaded and counted as built, as before.
    kNoFooter,
    // IndexDescriptor::mark_word, without a footer: what 4.1 and earlier wrote for a segment below the index build
    // threshold. Later versions write no .vi for such a segment.
    kEmptyMark,
};

// Tells from the footer of a .vi of `file_size` bytes whether it is complete. One small read at the end of the file, or
// of the whole file when it is shorter than a footer.
inline StatusOr<VectorIndexFileState> check_vector_index_file(RandomAccessFile* file, uint64_t file_size) {
    if (file_size == 0) {
        return VectorIndexFileState::kIncomplete;
    }
    if (file_size < VectorIndexFileFooter::kSize) {
        // Shorter than any index: an interrupted write, unless it is the empty-index mark.
        if (file_size != IndexDescriptor::mark_word.size()) {
            return VectorIndexFileState::kIncomplete;
        }
        std::string bytes(file_size, '\0');
        RETURN_IF_ERROR(file->read_at_fully(0, bytes.data(), bytes.size()));
        return bytes == IndexDescriptor::mark_word ? VectorIndexFileState::kEmptyMark
                                                   : VectorIndexFileState::kIncomplete;
    }
    std::string tail(VectorIndexFileFooter::kSize, '\0');
    RETURN_IF_ERROR(file->read_at_fully(file_size - tail.size(), tail.data(), tail.size()));
    auto footer = VectorIndexFileFooter::decode(tail);
    if (!footer.has_value()) {
        return VectorIndexFileState::kNoFooter;
    }
    return footer->content_length == file_size - VectorIndexFileFooter::kSize ? VectorIndexFileState::kComplete
                                                                              : VectorIndexFileState::kIncomplete;
}

} // namespace starrocks
