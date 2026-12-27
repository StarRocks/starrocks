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

#include "storage/rowset/bitshuffle_block_decoder.h"

#include <fmt/format.h>

#include <algorithm>

#include "base/string/faststring.h"
#include "common/logging.h"
#include "gutil/endian.h"
#include "storage/rowset/bitshuffle_page.h"
#include "storage/rowset/bitshuffle_wrapper.h"

namespace starrocks {

StatusOr<BitShuffleBlockDecoder> BitShuffleBlockDecoder::create(const Slice& compressed, size_t num_elements) {
    if (num_elements % 8 != 0) {
        return Status::InvalidArgument(fmt::format("{} bitshuffle elements, not a multiple of 8", num_elements));
    }
    size_t num_blocks = (num_elements + kBlockElements - 1) / kBlockElements;
    auto sizes_mismatch = [&]() {
        return Status::Corruption(
                fmt::format("the sizes of {} bitshuffle blocks don't add up to {} bytes", num_blocks, compressed.size));
    };
    std::vector<uint32_t> offsets(num_blocks);
    size_t offset = 0;
    for (size_t b = 0; b < num_blocks; ++b) {
        if (offset + sizeof(uint32_t) > compressed.size) {
            return sizes_mismatch();
        }
        offsets[b] = static_cast<uint32_t>(offset);
        offset += sizeof(uint32_t) + BigEndian::Load32(compressed.data + offset);
    }
    if (offset != compressed.size) {
        return sizes_mismatch();
    }
    return BitShuffleBlockDecoder(compressed, num_elements, std::move(offsets));
}

size_t BitShuffleBlockDecoder::elements_of_block(size_t b) const {
    DCHECK_LT(b, _offsets.size());
    return std::min(kBlockElements, _num_elements - b * kBlockElements);
}

Status BitShuffleBlockDecoder::decode_block(size_t b, uint8_t* out) const {
    DCHECK_LT(b, _offsets.size());
    auto* block = reinterpret_cast<uint8_t*>(_compressed.data) + _offsets[b];
    int64_t r = bitshuffle::decompress_lz4(block, out, elements_of_block(b), sizeof(uint8_t), kBlockElements);
    // decompress_lz4 returns the size of the block, header included, or an error if its data doesn't decode.
    if (r != static_cast<int64_t>(sizeof(uint32_t) + BigEndian::Load32(block))) {
        return Status::Corruption(fmt::format("failed to decode bitshuffle block {}: {}", b,
                                              r < 0 ? bitshuffle_error_msg(r) : fmt::format("read {} bytes", r)));
    }
    return Status::OK();
}

Status BitShuffleBlockDecoder::decode_all(const Slice& compressed, size_t num_elements, faststring* out) {
    out->resize(num_elements);
    int64_t r = bitshuffle::decompress_lz4(compressed.data, out->data(), num_elements, sizeof(uint8_t), 0);
    if (r < 0) {
        return Status::Corruption("bitshuffle decompress failed: " + bitshuffle_error_msg(r));
    }
    return Status::OK();
}

} // namespace starrocks
