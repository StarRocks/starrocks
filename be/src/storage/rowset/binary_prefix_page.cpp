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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/binary_prefix_page.cpp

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

#include "storage/rowset/binary_prefix_page.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>

#include "base/coding.h"
#include "base/string/faststring.h"
#include "base/string/slice.h"
#include "column/column.h"
#include "common/logging.h"
#include "gutil/strings/substitute.h"
#include "runtime/mem_pool.h"

namespace starrocks {

using strings::Substitute;

uint32_t BinaryPrefixPageBuilder::add(const uint8_t* vals, uint32_t add_count) {
    DCHECK(!_finished);
    if (add_count == 0) {
        return 0;
    }

    const auto* src = reinterpret_cast<const Slice*>(vals);
    if (_count == 0) {
        _first_entry.assign_copy(reinterpret_cast<const uint8_t*>(src->get_data()), src->get_size());
    }

    int i = 0;
    for (; i < add_count; ++i, ++src) {
        if (is_page_full()) {
            break;
        }
        const char* entry = src->data;
        size_t entry_len = src->size;
        int old_size = _buffer.size();

        int share_len;
        if (_count % RESTART_POINT_INTERVAL == 0) {
            share_len = 0;
            _restart_points_offset.push_back(old_size);
        } else {
            int max_share_len = std::min(_last_entry.size(), entry_len);
            share_len = max_share_len;
            for (int j = 0; j < max_share_len; ++j) {
                if (entry[j] != _last_entry[j]) {
                    share_len = j;
                    break;
                }
            }
        }
        int non_share_len = entry_len - share_len;

        put_varint32(&_buffer, share_len);
        put_varint32(&_buffer, non_share_len);
        _buffer.append(entry + share_len, non_share_len);

        _last_entry.clear();
        _last_entry.append(entry, entry_len);

        ++_count;
    }
    return i;
}

faststring* BinaryPrefixPageBuilder::finish() {
    DCHECK(!_finished);
    _finished = true;
    put_fixed32_le(&_buffer, (uint32_t)_count);
    uint8_t restart_point_internal = RESTART_POINT_INTERVAL;
    _buffer.append(&restart_point_internal, 1);
    auto restart_point_size = _restart_points_offset.size();
    for (uint32_t i = 0; i < restart_point_size; ++i) {
        put_fixed32_le(&_buffer, _restart_points_offset[i]);
    }
    put_fixed32_le(&_buffer, restart_point_size);
    return &_buffer;
}

template <LogicalType Type>
const uint8_t* BinaryPrefixPageDecoder<Type>::_decode_value_lengths(const uint8_t* ptr, uint32_t* shared,
                                                                    uint32_t* non_shared) {
    if ((ptr = decode_varint32_ptr(ptr, _footer_start, shared)) == nullptr) {
        return nullptr;
    }
    if ((ptr = decode_varint32_ptr(ptr, _footer_start, non_shared)) == nullptr) {
        return nullptr;
    }
    if (_footer_start - ptr < *non_shared) {
        return nullptr;
    }
    return ptr;
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::_read_next_value() {
    if (_cur_pos >= _num_values) {
        return Status::NotFound("no more value to read");
    }
    uint32_t shared_len;
    uint32_t non_shared_len;
    auto data_ptr = _decode_value_lengths(_next_ptr, &shared_len, &non_shared_len);
    if (data_ptr == nullptr) {
        return Status::Corruption(strings::Substitute("Failed to decode value at position $0", _cur_pos));
    }
    _current_value.resize(shared_len);
    _current_value.append(data_ptr, non_shared_len);
    _next_ptr = data_ptr + non_shared_len;
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::_seek_to_restart_point(uint32_t restart_point_index) {
    _cur_pos = restart_point_index * _restart_point_internal;
    _next_ptr = _get_restart_point(restart_point_index);
    _current_value_pending = false;
    return _read_next_value();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::init() {
    _cur_pos = 0;
    _next_ptr = reinterpret_cast<const uint8_t*>(_data.get_data());

    const uint8_t* end = _next_ptr + _data.get_size();
    _num_restarts = decode_fixed32_le(end - 4);
    _restarts_ptr = end - (_num_restarts + 1) * 4;
    _footer_start = _restarts_ptr - 4 - 1;
    _num_values = decode_fixed32_le(_footer_start);
    _restart_point_internal = decode_fixed8(_footer_start + 4);
    _parsed = true;
    _current_value_pending = false;
    return _read_next_value();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::seek_to_position_in_page(uint32_t pos) {
    DCHECK(_parsed);
    DCHECK_LE(pos, _num_values);

    // seek past the last value is valid
    if (pos == _num_values) {
        _cur_pos = _num_values;
        _current_value_pending = false;
        return Status::OK();
    }
    if (_current_value_pending && pos == _cur_pos) {
        // a read ended just before |pos|: decode its value from the one before it, without going back to a restart
        _current_value_pending = false;
        return _read_next_value();
    }

    uint32_t restart_point_index = pos / _restart_point_internal;
    RETURN_IF_ERROR(_seek_to_restart_point(restart_point_index));
    while (_cur_pos < pos) {
        _cur_pos++;
        RETURN_IF_ERROR(_read_next_value());
    }
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::seek_at_or_after_value(const void* value, bool* exact_match) {
    DCHECK(_parsed);
    Slice target = *reinterpret_cast<const Slice*>(value);

    uint32_t left = 0;
    uint32_t right = _num_restarts;
    // find the first restart point >= target. after loop,
    // - left == index of first restart point >= target when found
    // - left == _num_restarts when not found (all restart points < target)
    while (left < right) {
        uint32_t mid = left + (right - left) / 2;
        // read first entry at restart point `mid`
        RETURN_IF_ERROR(_seek_to_restart_point(mid));
        Slice mid_entry(_current_value);
        if (mid_entry.compare(target) < 0) {
            left = mid + 1;
        } else {
            right = mid;
        }
    }

    // then linear search from the last restart pointer < target.
    // when left == 0, all restart points >= target, so search from first one.
    // otherwise search from the last restart point < target, which is left - 1
    uint32_t search_index = left > 0 ? left - 1 : 0;
    RETURN_IF_ERROR(_seek_to_restart_point(search_index));
    while (true) {
        int cmp = Slice(_current_value).compare(target);
        if (cmp >= 0) {
            *exact_match = cmp == 0;
            return Status::OK();
        }
        _cur_pos++;
        RETURN_IF_ERROR(_read_next_value());
    }
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::_read_next_value_to_output(Slice prev, MemPool* mem_pool, Slice* output) {
    if (_cur_pos >= _num_values) {
        return Status::NotFound("no more value to read");
    }
    uint32_t shared_len;
    uint32_t non_shared_len;
    auto data_ptr = _decode_value_lengths(_next_ptr, &shared_len, &non_shared_len);
    if (data_ptr == nullptr) {
        return Status::Corruption(strings::Substitute("Failed to decode value at position $0", _cur_pos));
    }

    output->size = shared_len + non_shared_len;
    if (output->size > 0) {
        output->data = (char*)mem_pool->allocate(output->size);
        if (UNLIKELY(output->data == nullptr)) {
            return Status::InternalError("Mem usage has exceed the limit of BE");
        }
        memcpy(output->data, prev.data, shared_len);
        memcpy(output->data + shared_len, data_ptr, non_shared_len);
    }

    _next_ptr = data_ptr + non_shared_len;
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::_copy_current_to_output(MemPool* mem_pool, Slice* output) {
    output->size = _current_value.size();
    if (output->size > 0) {
        output->data = (char*)mem_pool->allocate(output->size);
        if (output->data == nullptr) {
            return Status::MemoryAllocFailed(strings::Substitute("failed to allocate $0 bytes", output->size));
        }
        memcpy(output->data, _current_value.data(), output->size);
    }
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::_next_value(faststring* value) {
    if (_cur_pos >= _num_values) {
        return Status::NotFound("no more value to read");
    }
    uint32_t shared_len;
    uint32_t non_shared_len;
    auto data_ptr = _decode_value_lengths(_next_ptr, &shared_len, &non_shared_len);
    if (data_ptr == nullptr) {
        return Status::Corruption(Substitute("Failed to decode value at position $0", _cur_pos));
    }
    value->resize(shared_len);
    value->append(data_ptr, non_shared_len);
    _next_ptr = data_ptr + non_shared_len;
    ++_cur_pos;
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::next_batch(size_t* n, Column* dst) {
    SparseRange<> read_range;
    uint32_t begin = current_index();
    read_range.add(Range<>(begin, begin + *n));
    RETURN_IF_ERROR(next_batch(read_range, dst));
    *n = current_index() - begin;
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPrefixPageDecoder<Type>::next_batch(const SparseRange<>& range, Column* dst) {
    DCHECK(_parsed);
    if (PREDICT_FALSE(_cur_pos >= _num_values)) {
        return Status::OK();
    }
    size_t to_read = std::min(static_cast<size_t>(range.span_size()), static_cast<size_t>(_num_values - _cur_pos));

    SparseRangeIterator<> iter = range.new_iterator();
    const bool read_any = to_read > 0;
    while (to_read > 0) {
        RETURN_IF_ERROR(seek_to_position_in_page(iter.begin()));
        Range<> r = iter.next(to_read);
        for (size_t i = 0; i < r.span_size(); ++i) {
            if (i > 0) {
                RETURN_IF_ERROR(_next_value(&_current_value));
            }
            Slice value(_current_value);
            if constexpr (Type == TYPE_CHAR) {
                // CHAR values are stored padded with '\0'
                value.size = strnlen(value.data, value.size);
            }
            bool ok = dst->append_strings(&value, 1);
            DCHECK(ok);
        }
        to_read -= r.span_size();
    }
    if (read_any) {
        // Leave the decoder after the last value read (or at the end), as the other decoders do: then current_index()
        // is the next position to read, and a read that follows without a seek continues there instead of returning
        // the last value again. That value is decoded only when it is read (seek_to_position_in_page()): it may be
        // large and never asked for, as when a lookup reads one short dictionary entry next to a long one.
        if (_cur_pos + 1 < _num_values) {
            ++_cur_pos;
            _current_value_pending = true;
        } else {
            _cur_pos = _num_values;
        }
    }
    return Status::OK();
}
template class BinaryPrefixPageDecoder<TYPE_CHAR>;
template class BinaryPrefixPageDecoder<TYPE_VARCHAR>;

} // namespace starrocks
