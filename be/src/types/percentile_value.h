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

#include "types/tdigest.h"

namespace starrocks {
class PercentileValue {
public:
    PercentileValue() { _type = TDIGEST; }

    explicit PercentileValue(double compression) : _tdigest(compression) { _type = TDIGEST; }

    // Without a length it would convert to a Slice that ends at the first zero byte.
    explicit PercentileValue(const char* src) = delete;

    // An empty digest if `src` is not a valid serialized value. Use deserialize() to tell the two apart.
    explicit PercentileValue(const Slice& src) : _type(TDIGEST) { (void)deserialize(src.data, src.size); }

    void add(float value) { _tdigest.add(value); }

    void add(float value, int64_t weight) { _tdigest.add(value, static_cast<float>(weight)); }

    void add_batch(const double* values, size_t count) { _tdigest.add_batch(values, count); }

    void merge(const PercentileValue* other) { _tdigest.merge(&other->_tdigest); }

    uint64_t serialize_size() const {
        //_type 1 bytes
        return 1 + _tdigest.serialize_size();
    }

    // ObjectColumn sizes its serialization buffers with this. Use heap_usage() to account for memory.
    uint64_t mem_usage() const { return 1 + _tdigest.serialize_size(); }

    size_t heap_usage() const { return _tdigest.heap_usage(); }

    size_t serialize(uint8_t* writer) const {
        *(writer) = _type;
        return _tdigest.serialize(writer + 1);
    }
    // Returns false, and leaves an empty digest, if `size` bytes do not hold a whole value.
    [[nodiscard]] bool deserialize(const char* data, size_t size) {
        if (size == 0 || *data != PercentileDataType::TDIGEST) {
            _tdigest = TDigest();
            return false;
        }
        return _tdigest.deserialize(data + 1, size - 1);
    }

    Value compression() const { return _tdigest.compression(); }

    Value quantile(Value q) { return _tdigest.quantile(q); }

    // Reset to an empty digest with a new compression, in place. Produces the
    // same state as constructing a fresh PercentileValue(compression) but reuses
    // this object: the inline TDigest's centroid vectors are empty (compression
    // is applied before any value is added), so move-assigning a freshly
    // constructed TDigest touches only scalar fields and does no heap work.
    void set_compression(double compression) { _tdigest = TDigest(compression); }

private:
    enum PercentileDataType { TDIGEST = 0 };
    TDigest _tdigest;
    PercentileDataType _type;
};
} // namespace starrocks
