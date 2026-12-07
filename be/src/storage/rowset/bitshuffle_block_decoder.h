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

#include <cstddef>
#include <cstdint>
#include <vector>

#include "base/string/slice.h"
#include "common/status.h"
#include "common/statusor.h"

namespace starrocks {

class faststring;

// Decodes 1-byte elements compressed by bitshuffle::compress_lz4 with the default block size one block at a time.
// bitshuffle compresses them in blocks of kBlockElements elements, each stored as a 4-byte big-endian size followed
// by its LZ4 data.
class BitShuffleBlockDecoder {
public:
    // bitshuffle's default block size for 1-byte elements, kept stable across bitshuffle versions.
    static constexpr size_t kBlockElements = 8192;

    // Indexes the blocks of `compressed`, which holds `num_elements` elements, a multiple of 8. Returns an error if
    // the block sizes don't add up to the size of `compressed`. `compressed` must outlive the decoder.
    static StatusOr<BitShuffleBlockDecoder> create(const Slice& compressed, size_t num_elements);

    size_t num_blocks() const { return _offsets.size(); }
    size_t block_elements() const { return kBlockElements; }
    // kBlockElements, or fewer for the last block.
    size_t elements_of_block(size_t b) const;

    // Decodes block b into `out`, which has room for elements_of_block(b) elements.
    Status decode_block(size_t b, uint8_t* out) const;

    // Decodes all `num_elements` elements of `compressed` at once into `out`, resized to num_elements.
    static Status decode_all(const Slice& compressed, size_t num_elements, faststring* out);
    Status decode_all(faststring* out) const { return decode_all(_compressed, _num_elements, out); }

private:
    BitShuffleBlockDecoder(const Slice& compressed, size_t num_elements, std::vector<uint32_t> offsets)
            : _compressed(compressed), _num_elements(num_elements), _offsets(std::move(offsets)) {}

    Slice _compressed;
    size_t _num_elements;
    // The offset of each block in _compressed.
    std::vector<uint32_t> _offsets;
};

} // namespace starrocks
