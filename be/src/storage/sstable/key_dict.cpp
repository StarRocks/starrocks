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

#include "storage/sstable/key_dict.h"

#include <algorithm>
#include <cstring>
#include <string_view>

#include "gutil/endian.h"
#include "storage/sstable/coding.h"
#include "storage/sstable/iterator.h"

namespace starrocks::sstable {

namespace {

constexpr uint8_t kKeyDictFormatVersion = 1;

// Length of the column segment that starts at |p|, with |n| bytes left in the key. When the key ends inside the
// segment, |*complete| is set to false and the rest of the key is returned.
size_t segment_length(const char* p, size_t n, const KeyColumnLayout& column, bool is_last, bool* complete) {
    if (column.fixed_width > 0) {
        *complete = n >= column.fixed_width;
        return *complete ? column.fixed_width : n;
    }
    if (is_last) {
        *complete = true;
        return n;
    }
    // A VARCHAR in the middle ends with 0x00 0x00; a 0x00 inside it is escaped as 0x00 0x01.
    size_t i = 0;
    while (i < n) {
        const void* zero = memchr(p + i, 0, n - i);
        if (zero == nullptr) {
            break;
        }
        const size_t pos = static_cast<const char*>(zero) - p;
        if (pos + 1 >= n) {
            break;
        }
        if (p[pos + 1] == 0) {
            *complete = true;
            return pos + 2;
        }
        i = pos + 2;
    }
    *complete = false;
    return n;
}

void put_code(std::string* dst, uint32_t code, uint32_t width) {
    if (width == 1) {
        dst->push_back(static_cast<char>(code));
    } else {
        dst->push_back(static_cast<char>(code >> 8));
        dst->push_back(static_cast<char>(code & 0xff));
    }
}

uint64_t prefix_of(const char* p, size_t n) {
    uint64_t v = 0;
    if (n >= sizeof(v)) {
        memcpy(&v, p, sizeof(v));
    } else {
        memcpy(&v, p, n);
    }
    return BigEndian::FromHost64(v);
}

// Whether two byte strings of the same prefix (see prefix_of) are equal.
bool same_bytes_after_prefix(const Slice& a, const Slice& b) {
    if (a.size != b.size) {
        return false;
    }
    if (a.size <= 8) {
        return true;
    }
    if (a.size <= 16) {
        uint64_t x;
        uint64_t y;
        memcpy(&x, a.data + a.size - 8, sizeof(x));
        memcpy(&y, b.data + b.size - 8, sizeof(y));
        return x == y;
    }
    return memcmp(a.data + 8, b.data + 8, a.size - 8) == 0;
}

size_t slot_hash(uint64_t prefix, size_t length) {
    return static_cast<size_t>(((prefix ^ (length * 0x9e3779b97f4a7c15ULL)) * 0xff51afd7ed558ccdULL) >> 32);
}

bool same_layout(const KeyLayout& a, const KeyLayout& b) {
    return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin(), [](const auto& x, const auto& y) {
               return x.fixed_width == y.fixed_width;
           });
}

} // namespace

StatusOr<std::shared_ptr<const KeyDict>> KeyDict::create(KeyLayout layout, std::vector<ColumnDict> columns) {
    std::shared_ptr<KeyDict> dict(new KeyDict());
    dict->_layout = std::move(layout);
    dict->_columns = std::move(columns);
    RETURN_IF_ERROR(dict->_init());
    return std::shared_ptr<const KeyDict>(std::move(dict));
}

Status KeyDict::_init() {
    if (_columns.empty()) {
        return Status::InvalidArgument("key dictionary without any column");
    }
    _dict_of_column.assign(_layout.size(), -1);
    _value_prefixes.resize(_columns.size());
    _value_slots.resize(_columns.size());
    _memory_usage = sizeof(KeyDict) + _layout.size() * (sizeof(KeyColumnLayout) + sizeof(int32_t));
    for (size_t i = 0; i < _columns.size(); ++i) {
        const auto& column = _columns[i];
        if (column.column >= _layout.size() || (i > 0 && column.column <= _columns[i - 1].column)) {
            return Status::Corruption("bad key dictionary column");
        }
        if (column.values.empty() || column.values.size() > kMaxCardinality) {
            return Status::Corruption("bad key dictionary size");
        }
        const bool is_last = column.column + 1 == _layout.size();
        for (size_t j = 0; j < column.values.size(); ++j) {
            const auto& value = column.values[j];
            bool complete = false;
            if (value.empty() ||
                segment_length(value.data(), value.size(), _layout[column.column], is_last, &complete) !=
                        value.size() ||
                !complete) {
                return Status::Corruption("bad key dictionary value");
            }
            if (j > 0 && Slice(column.values[j - 1]).compare(Slice(value)) >= 0) {
                return Status::Corruption("key dictionary values are not sorted");
            }
            _memory_usage += sizeof(std::string) + value.capacity();
            _value_prefixes[i].push_back(prefix_of(value.data(), value.size()));
        }
        _memory_usage += _value_prefixes[i].capacity() * sizeof(uint64_t);
        // At most half full, so that a probe for a segment that is not a value ends soon.
        size_t num_slots = 4;
        while (num_slots < 2 * column.values.size()) {
            num_slots *= 2;
        }
        auto& slots = _value_slots[i];
        slots.assign(num_slots, -1);
        for (size_t j = 0; j < column.values.size(); ++j) {
            size_t slot = slot_hash(_value_prefixes[i][j], column.values[j].size()) & (num_slots - 1);
            while (slots[slot] >= 0) {
                slot = (slot + 1) & (num_slots - 1);
            }
            slots[slot] = static_cast<int32_t>(j);
        }
        _memory_usage += slots.capacity() * sizeof(int32_t);
        _dict_of_column[column.column] = static_cast<int32_t>(i);
        _parsed_columns = column.column + 1;
    }
    _memory_usage += _columns.size() * sizeof(ColumnDict);
    std::string serialized;
    serialize(&serialized);
    _fingerprint = std::hash<std::string>()(serialized);
    return Status::OK();
}

bool KeyDict::same_as(const KeyDict& other) const {
    if (this == &other) {
        return true;
    }
    if (_fingerprint != other._fingerprint || !same_layout(_layout, other._layout) ||
        _columns.size() != other._columns.size()) {
        return false;
    }
    for (size_t i = 0; i < _columns.size(); ++i) {
        if (_columns[i].column != other._columns[i].column || _columns[i].values != other._columns[i].values) {
            return false;
        }
    }
    return true;
}

size_t KeyEncodeCache::_entry_of(const std::shared_ptr<const KeyDict>& dict) {
    for (size_t i = 0; i < _entries.size(); ++i) {
        if (_entries[i].dict == dict || _entries[i].dict->same_as(*dict)) {
            return i;
        }
    }
    auto& entry = _entries.emplace_back();
    entry.dict = dict;
    entry.offsets.assign(_num_keys, -1);
    entry.sizes.assign(_num_keys, 0);
    return _entries.size() - 1;
}

Slice KeyEncodeCache::encode(const std::shared_ptr<const KeyDict>& dict, const Slice* keys, size_t index) {
    DCHECK_LT(index, _num_keys);
    if (dict != _last_dict) {
        _last_entry = _entry_of(dict);
        _last_dict = dict;
    }
    Entry* entry = &_entries[_last_entry];
    if (entry->offsets[index] < 0) {
        entry->dict->encode(keys[index], &_scratch);
        entry->offsets[index] = static_cast<int64_t>(entry->data.size());
        entry->sizes[index] = static_cast<uint32_t>(_scratch.size());
        entry->data.append(_scratch);
    }
    return {entry->data.data() + entry->offsets[index], entry->sizes[index]};
}

void KeyDict::serialize(std::string* dst) const {
    dst->push_back(static_cast<char>(kKeyDictFormatVersion));
    PutVarint32(dst, _layout.size());
    for (const auto& column : _layout) {
        PutVarint32(dst, column.fixed_width);
    }
    PutVarint32(dst, _columns.size());
    for (const auto& column : _columns) {
        PutVarint32(dst, column.column);
        PutVarint32(dst, column.values.size());
        for (const auto& value : column.values) {
            PutLengthPrefixedSlice(dst, Slice(value));
        }
    }
}

StatusOr<std::shared_ptr<const KeyDict>> KeyDict::deserialize(const Slice& data) {
    Slice input = data;
    if (input.size < 1 || static_cast<uint8_t>(input.data[0]) != kKeyDictFormatVersion) {
        return Status::Corruption("unknown key dictionary format");
    }
    input.remove_prefix(1);
    uint32_t num_layout = 0;
    if (!GetVarint32(&input, &num_layout) || num_layout > input.size) {
        return Status::Corruption("bad key dictionary layout");
    }
    KeyLayout layout(num_layout);
    for (auto& column : layout) {
        if (!GetVarint32(&input, &column.fixed_width)) {
            return Status::Corruption("bad key dictionary layout");
        }
    }
    uint32_t num_columns = 0;
    if (!GetVarint32(&input, &num_columns) || num_columns > num_layout) {
        return Status::Corruption("bad key dictionary columns");
    }
    std::vector<ColumnDict> columns(num_columns);
    for (auto& column : columns) {
        uint32_t num_values = 0;
        if (!GetVarint32(&input, &column.column) || !GetVarint32(&input, &num_values) || num_values > kMaxCardinality) {
            return Status::Corruption("bad key dictionary column");
        }
        column.values.reserve(num_values);
        for (uint32_t i = 0; i < num_values; ++i) {
            Slice value;
            if (!GetLengthPrefixedSlice(&input, &value)) {
                return Status::Corruption("bad key dictionary value");
            }
            column.values.emplace_back(value.data, value.size);
        }
    }
    if (input.size != 0) {
        return Status::Corruption("trailing bytes after key dictionary");
    }
    return create(std::move(layout), std::move(columns));
}

int32_t KeyDict::_find(size_t d, const Slice& segment, uint64_t prefix) const {
    const auto& slots = _value_slots[d];
    const size_t mask = slots.size() - 1;
    for (size_t slot = slot_hash(prefix, segment.size) & mask;; slot = (slot + 1) & mask) {
        const int32_t i = slots[slot];
        if (i < 0) {
            return -1;
        }
        if (_value_prefixes[d][i] == prefix && same_bytes_after_prefix(Slice(_columns[d].values[i]), segment)) {
            return i;
        }
    }
}

size_t KeyDict::_lower_bound(size_t d, const Slice& segment, uint64_t prefix) const {
    const auto& values = _columns[d].values;
    const auto& prefixes = _value_prefixes[d];
    size_t lo = 0;
    size_t hi = values.size();
    while (lo < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        const bool less = prefixes[mid] != prefix ? prefixes[mid] < prefix : Slice(values[mid]).compare(segment) < 0;
        if (less) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

void KeyDict::encode(const Slice& key, std::string* dst) const {
    dst->clear();
    const char* p = key.data;
    size_t n = key.size;
    for (size_t c = 0; c < _parsed_columns && n > 0; ++c) {
        bool complete = false;
        const size_t len = segment_length(p, n, _layout[c], c + 1 == _layout.size(), &complete);
        const int32_t d = _dict_of_column[c];
        if (d >= 0) {
            const auto& values = _columns[d].values;
            const uint32_t width = code_width(values.size());
            const Slice segment(p, len);
            const uint64_t prefix = prefix_of(p, len);
            const int32_t found = complete ? _find(d, segment, prefix) : -1;
            if (found >= 0) {
                put_code(dst, 2 * static_cast<uint32_t>(found) + 1, width);
            } else {
                // Not in the dictionary, or cut short: escape, then the raw bytes. All the values between
                // values[index - 1] and values[index] share this code and are ordered by their raw bytes.
                const auto index = static_cast<uint32_t>(_lower_bound(d, segment, prefix));
                put_code(dst, 2 * index, width);
                dst->append(p, len);
            }
        } else {
            dst->append(p, len);
        }
        p += len;
        n -= len;
        if (!complete) {
            return;
        }
    }
    dst->append(p, n);
}

Status KeyDict::decode(const Slice& stored, std::string* dst) const {
    dst->clear();
    const char* p = stored.data;
    size_t n = stored.size;
    for (size_t c = 0; c < _parsed_columns && n > 0; ++c) {
        const int32_t d = _dict_of_column[c];
        if (d >= 0) {
            const auto& values = _columns[d].values;
            const uint32_t width = code_width(values.size());
            if (n < width) {
                return Status::Corruption("bad dictionary encoded key: truncated code");
            }
            const uint32_t code =
                    width == 1 ? static_cast<uint8_t>(p[0])
                               : (static_cast<uint32_t>(static_cast<uint8_t>(p[0])) << 8) | static_cast<uint8_t>(p[1]);
            p += width;
            n -= width;
            if ((code & 1) != 0) {
                if ((code >> 1) >= values.size()) {
                    return Status::Corruption("bad dictionary encoded key: code out of range");
                }
                dst->append(values[code >> 1]);
                continue;
            }
            if ((code >> 1) > values.size()) {
                return Status::Corruption("bad dictionary encoded key: escape out of range");
            }
            // An escape: the raw bytes of the column follow.
        }
        bool complete = false;
        const size_t len = segment_length(p, n, _layout[c], c + 1 == _layout.size(), &complete);
        dst->append(p, len);
        p += len;
        n -= len;
        if (!complete) {
            return Status::OK();
        }
    }
    dst->append(p, n);
    return Status::OK();
}

KeyDictCollector::KeyDictCollector(KeyLayout layout, uint32_t max_cardinality)
        : _layout(std::move(layout)),
          _max_cardinality(std::min(max_cardinality, KeyDict::kMaxCardinality)),
          _states(_layout.size()) {
    for (size_t c = 1; c < _layout.size(); ++c) {
        if (_layout[c].fixed_width == 1 || _max_cardinality == 0) {
            continue;
        }
        _states[c].candidate = true;
        _parsed_columns = c + 1;
    }
}

void KeyDictCollector::_insert(ColumnState* state, const Slice& value) {
    const std::string_view view(value.data, value.size);
    if (state->values.find(view) != state->values.end()) {
        return;
    }
    if (state->values.size() >= _max_cardinality) {
        state->overflow = true;
        state->values.clear();
        state->last.clear();
        return;
    }
    state->values.emplace(view);
}

void KeyDictCollector::add_seed(const KeyDict& dict) {
    if (!same_layout(dict.layout(), _layout)) {
        return;
    }
    for (const auto& column : dict.columns()) {
        auto& state = _states[column.column];
        if (!state.candidate || state.overflow) {
            continue;
        }
        state.seeded = true;
        for (const auto& value : column.values) {
            _insert(&state, Slice(value));
            if (state.overflow) {
                break;
            }
        }
    }
}

void KeyDictCollector::add(const Slice& key) {
    const char* p = key.data;
    size_t n = key.size;
    for (size_t c = 0; c < _parsed_columns && n > 0; ++c) {
        bool complete = false;
        const size_t len = segment_length(p, n, _layout[c], c + 1 == _layout.size(), &complete);
        if (!complete) {
            return;
        }
        auto& state = _states[c];
        if (state.candidate && !state.overflow) {
            const Slice segment(p, len);
            state.bytes += len;
            if (++state.count > 1 && !state.decreased && segment.compare(Slice(state.last)) < 0) {
                state.decreased = true;
            }
            if (!state.decreased) {
                state.last.assign(p, len);
            }
            _insert(&state, segment);
        }
        p += len;
        n -= len;
    }
}

bool KeyDictCollector::exhausted() const {
    return std::none_of(_states.begin(), _states.end(), [](const auto& s) { return s.candidate && !s.overflow; });
}

StatusOr<std::shared_ptr<const KeyDict>> KeyDictCollector::finish(bool complete) {
    std::vector<KeyDict::ColumnDict> columns;
    for (size_t c = 0; c < _states.size(); ++c) {
        auto& state = _states[c];
        if (!state.candidate || state.overflow || state.values.empty() || state.count == 0) {
            continue;
        }
        if (!complete && !state.seeded && !state.decreased) {
            continue;
        }
        // The codes must save at least a byte per key, and, when every key is known, more than the dictionary costs.
        const uint64_t width = KeyDict::code_width(state.values.size());
        if (state.bytes < state.count * (width + 1)) {
            continue;
        }
        if (complete) {
            uint64_t dict_bytes = 0;
            for (const auto& value : state.values) {
                dict_bytes += value.size() + 1;
            }
            if (state.bytes - state.count * width <= dict_bytes) {
                continue;
            }
        }
        columns.push_back(
                {static_cast<uint32_t>(c), std::vector<std::string>(state.values.begin(), state.values.end())});
    }
    if (columns.empty()) {
        return std::shared_ptr<const KeyDict>();
    }
    return KeyDict::create(_layout, std::move(columns));
}

namespace {

class KeyDictIterator final : public Iterator {
public:
    KeyDictIterator(Iterator* iter, std::shared_ptr<const KeyDict> dict) : _iter(iter), _dict(std::move(dict)) {}
    ~KeyDictIterator() override { delete _iter; }

    bool Valid() const override { return _status.ok() && _iter->Valid(); }
    void SeekToFirst() override {
        _iter->SeekToFirst();
        _decode();
    }
    void SeekToLast() override {
        _iter->SeekToLast();
        _decode();
    }
    void Seek(const Slice& target) override {
        _dict->encode(target, &_target);
        _iter->Seek(Slice(_target));
        _decode();
    }
    void Next() override {
        _iter->Next();
        _decode();
    }
    void Prev() override {
        _iter->Prev();
        _decode();
    }
    Slice key() const override { return Slice(_key); }
    Slice value() const override { return _iter->value(); }
    Status status() const override { return _status.ok() ? _iter->status() : _status; }
    uint64_t max_rss_rowid() const override { return _iter->max_rss_rowid(); }
    uint32_t shared_rssid() const override { return _iter->shared_rssid(); }
    int64_t shared_version() const override { return _iter->shared_version(); }
    int32_t rssid_offset() const override { return _iter->rssid_offset(); }
    DelVectorPtr delvec() const override { return _iter->delvec(); }

private:
    void _decode() {
        if (_iter->Valid()) {
            auto st = _dict->decode(_iter->key(), &_key);
            if (!st.ok()) {
                _status = std::move(st);
            }
        }
    }

    Iterator* _iter;
    std::shared_ptr<const KeyDict> _dict;
    std::string _key;
    std::string _target;
    Status _status;
};

} // namespace

Iterator* NewKeyDictIterator(Iterator* iter, std::shared_ptr<const KeyDict> dict) {
    return new KeyDictIterator(iter, std::move(dict));
}

} // namespace starrocks::sstable
