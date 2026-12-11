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

// This file is based on code available under the Apache license here:
//
//   https://github.com/apache/arrow/blob/main/cpp/src/arrow/util/byte_stream_split_internal.h

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <array>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <vector>

namespace starrocks::ByteStreamSplitUtil {

//
// SIMD implementations (defined and explicitly instantiated in byte_stream_split.cpp)
//

#if defined(__ARM_NEON) || defined(__SSE4_2__)
template <int kNumStreams>
void ByteStreamSplitDecodeSimd128(const uint8_t* data, int width, int64_t num_values, int64_t stride, uint8_t* out);

template <int kNumStreams>
void ByteStreamSplitEncodeSimd128(const uint8_t* raw_values, int width, int64_t num_values, uint8_t* output_buffer_raw);
#endif

#if defined(__AVX2__)
template <int kNumStreams>
void ByteStreamSplitDecodeAvx2(const uint8_t* data, int width, int64_t num_values, int64_t stride, uint8_t* out);

template <int kNumStreams>
void ByteStreamSplitEncodeAvx2(const uint8_t* raw_values, int width, int64_t num_values, uint8_t* output_buffer_raw);
#endif

#if defined(__ARM_NEON) || defined(__SSE4_2__)
template <int kNumStreams>
void ByteStreamSplitDecodeSimd(const uint8_t* data, int width, int64_t num_values, int64_t stride, uint8_t* out);

template <int kNumStreams>
void ByteStreamSplitEncodeSimd(const uint8_t* raw_values, int width, int64_t num_values, uint8_t* output_buffer_raw);
#endif

//
// Scalar implementations
//

inline void DoSplitStreams(const uint8_t* src, int width, int64_t nvalues, uint8_t** dest_streams) {
    // Value empirically chosen to provide the best performance on the author's machine
    constexpr int kBlockSize = 32;

    while (nvalues >= kBlockSize) {
        for (int stream = 0; stream < width; ++stream) {
            uint8_t* dest = dest_streams[stream];
            for (int i = 0; i < kBlockSize; i += 8) {
                uint64_t a = src[stream + i * width];
                uint64_t b = src[stream + (i + 1) * width];
                uint64_t c = src[stream + (i + 2) * width];
                uint64_t d = src[stream + (i + 3) * width];
                uint64_t e = src[stream + (i + 4) * width];
                uint64_t f = src[stream + (i + 5) * width];
                uint64_t g = src[stream + (i + 6) * width];
                uint64_t h = src[stream + (i + 7) * width];
#if __BYTE_ORDER == __LITTLE_ENDIAN
                uint64_t r = a | (b << 8) | (c << 16) | (d << 24) | (e << 32) | (f << 40) | (g << 48) | (h << 56);
#else
                uint64_t r = (a << 56) | (b << 48) | (c << 40) | (d << 32) | (e << 24) | (f << 16) | (g << 8) | h;
#endif
                memcpy(&dest[i], &r, sizeof(r));
            }
            dest_streams[stream] += kBlockSize;
        }
        src += width * kBlockSize;
        nvalues -= kBlockSize;
    }

    // Epilog
    for (int stream = 0; stream < width; ++stream) {
        uint8_t* dest = dest_streams[stream];
        for (int64_t i = 0; i < nvalues; ++i) {
            dest[i] = src[stream + i * width];
        }
    }
}

inline void DoMergeStreams(const uint8_t** src_streams, int width, int64_t nvalues, uint8_t* dest) {
    // Value empirically chosen to provide the best performance on the author's machine
    constexpr int kBlockSize = 128;

    while (nvalues >= kBlockSize) {
        for (int stream = 0; stream < width; ++stream) {
            // Take kBlockSize bytes from the given stream and spread them
            // to their logical places in destination.
            const uint8_t* src = src_streams[stream];
            for (int i = 0; i < kBlockSize; i += 8) {
                uint64_t v = 0;
                memcpy(&v, &src[i], sizeof(v));
#if __BYTE_ORDER == __LITTLE_ENDIAN
                dest[stream + i * width] = static_cast<uint8_t>(v);
                dest[stream + (i + 1) * width] = static_cast<uint8_t>(v >> 8);
                dest[stream + (i + 2) * width] = static_cast<uint8_t>(v >> 16);
                dest[stream + (i + 3) * width] = static_cast<uint8_t>(v >> 24);
                dest[stream + (i + 4) * width] = static_cast<uint8_t>(v >> 32);
                dest[stream + (i + 5) * width] = static_cast<uint8_t>(v >> 40);
                dest[stream + (i + 6) * width] = static_cast<uint8_t>(v >> 48);
                dest[stream + (i + 7) * width] = static_cast<uint8_t>(v >> 56);
#else
                dest[stream + i * width] = static_cast<uint8_t>(v >> 56);
                dest[stream + (i + 1) * width] = static_cast<uint8_t>(v >> 48);
                dest[stream + (i + 2) * width] = static_cast<uint8_t>(v >> 40);
                dest[stream + (i + 3) * width] = static_cast<uint8_t>(v >> 32);
                dest[stream + (i + 4) * width] = static_cast<uint8_t>(v >> 24);
                dest[stream + (i + 5) * width] = static_cast<uint8_t>(v >> 16);
                dest[stream + (i + 6) * width] = static_cast<uint8_t>(v >> 8);
                dest[stream + (i + 7) * width] = static_cast<uint8_t>(v);
#endif
            }
            src_streams[stream] += kBlockSize;
        }
        dest += width * kBlockSize;
        nvalues -= kBlockSize;
    }

    // Epilog
    for (int stream = 0; stream < width; ++stream) {
        const uint8_t* src = src_streams[stream];
        for (int64_t i = 0; i < nvalues; ++i) {
            dest[stream + i * width] = src[i];
        }
    }
}

template <int kNumStreams>
void ByteStreamSplitEncodeScalar(const uint8_t* raw_values, int width, const int64_t num_values, uint8_t* out) {
    assert(width == kNumStreams);
    std::array<uint8_t*, kNumStreams> dest_streams;
    for (int stream = 0; stream < kNumStreams; ++stream) {
        dest_streams[stream] = &out[stream * num_values];
    }
    DoSplitStreams(raw_values, kNumStreams, num_values, dest_streams.data());
}

inline void ByteStreamSplitEncodeScalarDynamic(const uint8_t* raw_values, int width, const int64_t num_values,
                                               uint8_t* out) {
    std::vector<uint8_t*> dest_streams(width);
    for (int stream = 0; stream < width; ++stream) {
        dest_streams[stream] = &out[stream * num_values];
    }
    DoSplitStreams(raw_values, width, num_values, dest_streams.data());
}

template <int kNumStreams>
void ByteStreamSplitDecodeScalar(const uint8_t* data, int width, int64_t num_values, int64_t stride, uint8_t* out) {
    assert(width == kNumStreams);
    std::array<const uint8_t*, kNumStreams> src_streams;
    for (int stream = 0; stream < kNumStreams; ++stream) {
        src_streams[stream] = &data[stream * stride];
    }
    DoMergeStreams(src_streams.data(), kNumStreams, num_values, out);
}

inline void ByteStreamSplitDecodeScalarDynamic(const uint8_t* data, int width, int64_t num_values, int64_t stride,
                                               uint8_t* out) {
    std::vector<const uint8_t*> src_streams(width);
    for (int stream = 0; stream < width; ++stream) {
        src_streams[stream] = &data[stream * stride];
    }
    DoMergeStreams(src_streams.data(), width, num_values, out);
}

void ByteStreamSplitEncode(const uint8_t* raw_values, int width, int64_t num_values, uint8_t* out);
void ByteStreamSplitDecode(const uint8_t* data, int width, int64_t num_values, int64_t stride, uint8_t* out);

} // namespace starrocks::ByteStreamSplitUtil
