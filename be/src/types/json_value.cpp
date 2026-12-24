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

#include "types/json_value.h"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstring>
#include <string>
#include <vector>

#include "base/container/raw_container.h"
#include "base/status.h"
#include "base/statusor.h"
#include "base/types/int128.h"
#include "common/config_json_flat_fwd.h"
#include "types/json_text.h"
#include "types/json_value_converter.h"
#include "velocypack/ValueType.h"
#include "velocypack/vpack.h"

namespace arangodb::velocypack {
// Defined in velocypack's Dumper.cpp, which uses it for doubles.
int fpconv_dtoa(double fp, char dest[24]);
} // namespace arangodb::velocypack

namespace starrocks {

JsonValue::JsonValue(const VSlice& slice) {
    assign(Slice(slice.start(), slice.byteSize()));
}

void JsonValue::assign(const vpack::Builder& b) {
    binary_.assign((const char*)b.data(), (size_t)b.size());
}

Status fromVPackException(const vpack::Exception& e) {
    return Status::JsonFormatError(Slice(e.what()));
}

template <class Ret, class Fn>
static inline StatusOr<Ret> callVPack(Fn fn) {
    try {
        return fn();
    } catch (const vpack::Exception& e) {
        return fromVPackException(e);
    }
}

JsonType fromVPackType(vpack::ValueType type) {
    switch (type) {
    case vpack::ValueType::Null:
    case vpack::ValueType::None:
        return JsonType::JSON_NULL;
    case vpack::ValueType::Bool:
        return JsonType::JSON_BOOL;
    case vpack::ValueType::Array:
        return JsonType::JSON_ARRAY;
    case vpack::ValueType::Object:
        return JsonType::JSON_OBJECT;
    case vpack::ValueType::Double:
    case vpack::ValueType::Int:
    case vpack::ValueType::UInt:
    case vpack::ValueType::SmallInt:
        return JsonType::JSON_NUMBER;
    case vpack::ValueType::String:
        return JsonType::JSON_STRING;
    default:
        DCHECK(false);
        return JsonType::JSON_NULL;
    }
}

vpack::Slice noneJsonSlice() {
    return vpack::Slice::noneSlice();
}

vpack::Slice nullJsonSlice() {
    return vpack::Slice::nullSlice();
}

vpack::Slice emptyStringJsonSlice() {
    return vpack::Slice::emptyStringSlice();
}

static bool is_json_start_char(char ch) {
    return ch == '{' || ch == '[' || ch == '"';
}

int JsonValue::max_nesting_depth() {
    // A positive config value sets the cap; 0 or below falls back to the built-in default so the
    // guard cannot be silently disabled (e.g. before config::init() runs the value is still 0).
    int cap = config::json_max_parse_nesting_depth;
    return cap > 0 ? cap : 1024;
}

vpack::Options JsonValue::parse_options_from_config() {
    vpack::Options options = vpack::Options::Defaults;
    options.maxNestingDepth = static_cast<unsigned int>(max_nesting_depth());
    return options;
}

StatusOr<JsonValue> JsonValue::parse_json_or_string(const Slice& src) {
    if (src.size > kJSONLengthLimit) {
        return Status::NotSupported("JSON string exceed maximum length 16MB");
    }
    try {
        if (src.empty()) {
            return JsonValue(emptyStringJsonSlice());
        }
        // Check the first character for its type
        auto end = src.get_data() + src.get_size();
        auto iter = std::find_if_not(src.get_data(), end, std::iswspace);
        if (iter != end && is_json_start_char(*iter)) {
            // Parse it as an object or array. Invalid JSON is common in dirty data, so use the parser's
            // error-code API: reporting it by throwing costs a full C++ unwind per row and serializes all
            // threads on the unwinder lock.
            vpack::Exception error(vpack::Exception::InternalError);
            vpack::Options options = parse_options_from_config();
            auto b = vpack::Parser::tryFromJson(src.get_data(), src.get_size(), &error, &options);
            if (b == nullptr) {
                return fromVPackException(error);
            }
            JsonValue res;
            res.assign(*b);
            return res;
        } else {
            // Consider it as a sub-type string
            return from_string(src);
        }
    } catch (const vpack::Exception& e) {
        return fromVPackException(e);
    }
    return Status::OK();
}

StatusOr<JsonValue> JsonValue::parse_json_text(const Slice& src) {
    if (src.size > kJSONLengthLimit) {
        return Status::NotSupported("JSON string exceed maximum length 16MB");
    }
    try {
        // The velocypack parser builds a number that ends the input digit by digit instead of converting it as a
        // whole, so a bare 0.3 comes back as the next double. A trailing space sends it through the exact
        // conversion; only a bare scalar can end without a closing bracket or quote, and it is short.
        std::string padded;
        Slice text = src;
        if (!src.empty()) {
            const char last = src.get_data()[src.get_size() - 1];
            if (last != '}' && last != ']' && last != '"') {
                padded.reserve(src.get_size() + 1);
                padded.append(src.get_data(), src.get_size());
                padded.push_back(' ');
                text = Slice(padded);
            }
        }
        vpack::Exception error(vpack::Exception::InternalError);
        vpack::Options options = parse_options_from_config();
        auto b = vpack::Parser::tryFromJson(text.get_data(), text.get_size(), &error, &options);
        if (b == nullptr) {
            return fromVPackException(error);
        }
        JsonValue res;
        res.assign(*b);
        return res;
    } catch (const vpack::Exception& e) {
        return fromVPackException(e);
    }
}

Status JsonValue::parse(const Slice& src, JsonValue* out) {
    ASSIGN_OR_RETURN(auto json_value, parse_json_or_string(src));
    *out = std::move(json_value);
    return {};
}

StatusOr<JsonValue> JsonValue::parse(const Slice& src) {
    JsonValue json;
    RETURN_IF_ERROR(parse(src, &json));
    return json;
}

JsonValue JsonValue::from_null() {
    return JsonValue(nullJsonSlice());
}

JsonValue JsonValue::from_none() {
    return JsonValue(noneJsonSlice());
}

JsonValue JsonValue::from_int(int64_t value) {
    vpack::Builder builder;
    builder.add(vpack::Value(value));
    return JsonValue(builder.slice());
}

JsonValue JsonValue::from_uint(uint64_t value) {
    vpack::Builder builder;
    builder.add(vpack::Value(value));
    return JsonValue(builder.slice());
}

JsonValue JsonValue::from_bool(bool value) {
    vpack::Builder builder;
    builder.add(vpack::Value(value));
    return JsonValue(builder.slice());
}

JsonValue JsonValue::from_double(double value) {
    vpack::Builder builder;
    builder.add(vpack::Value(value));
    return JsonValue(builder.slice());
}

JsonValue JsonValue::from_string(const Slice& value) {
    vpack::Builder builder;
    builder.add(vpack::Value(value.to_string()));
    return JsonValue(builder.slice());
}

StatusOr<JsonValue> JsonValue::from_simdjson(simdjson::ondemand::value* value) {
    return convert_from_simdjson(*value);
}

StatusOr<JsonValue> JsonValue::from_simdjson(simdjson::ondemand::object* obj) {
    return convert_from_simdjson(*obj);
}

size_t JsonValue::serialize(uint8_t* dst) const {
    memcpy(dst, binary_.data(), binary_.size());
    return serialize_size();
}

uint64_t JsonValue::serialize_size() const {
    return binary_.size();
}

namespace {

// What JsonTextWriter does with each byte of a string; the escapes follow the Dumper's EscapeTable.
enum JsonTextByteKind : uint8_t { kPlain = 0, kEscape, kUtf8Lead2, kUtf8Lead3, kUtf8Lead4, kSkip };

struct JsonTextByteTables {
    JsonTextByteKind kind[256];
    char escape[128];
    constexpr JsonTextByteTables() : kind(), escape() {
        for (int c = 0; c < 0x20; ++c) {
            kind[c] = kEscape;
            escape[c] = 'u';
        }
        escape['\b'] = 'b';
        escape['\t'] = 't';
        escape['\n'] = 'n';
        escape['\f'] = 'f';
        escape['\r'] = 'r';
        kind['"'] = kEscape;
        escape['"'] = '"';
        kind['\\'] = kEscape;
        escape['\\'] = '\\';
        // The Dumper leaves a byte it cannot read as a UTF-8 lead byte out of the output.
        for (int c = 0x80; c < 0x100; ++c) {
            if (c >= 0xf8 || c < 0xc0) {
                kind[c] = kSkip;
            } else if (c >= 0xf0) {
                kind[c] = kUtf8Lead4;
            } else if (c >= 0xe0) {
                kind[c] = kUtf8Lead3;
            } else {
                kind[c] = kUtf8Lead2;
            }
        }
    }
};
constexpr JsonTextByteTables kJsonTextBytes{};

// Writes a velocypack value as JSON text. The output is byte for byte what vpack::Dumper
// writes with Options::Defaults plus singleLinePrettyPrint, which to_string used before:
// ", " between items, ": " after keys, '/' and non-ASCII bytes kept as they are.
// The Dumper pushes every byte through a virtual sink call; this writer copies runs of
// bytes that need no escaping at once and writes into reserved space.
// Values JSON has no text for (binary, dates, custom types, NaN...) go through the Dumper,
// so they fail or print the same way as before.
class JsonTextWriter {
public:
    explicit JsonTextWriter(std::string* out) : _out(out), _len(out->size()) {}

    void write(const vpack::Slice& slice) {
        // The text is usually a little longer than the velocypack bytes; the Dumper reserves those too.
        _reserve(slice.byteSize() + slice.byteSize() / 4 + 16);
        _write_value(slice);
    }

    // Shrinks the string to the bytes written.
    void finish() { _out->resize(_len); }

private:
    void _write_value(const vpack::Slice& slice) {
        switch (slice.type()) {
        case vpack::ValueType::Null:
            _append("null", 4);
            break;
        case vpack::ValueType::Bool:
            if (slice.getBool()) {
                _append("true", 4);
            } else {
                _append("false", 5);
            }
            break;
        case vpack::ValueType::Array: {
            _push('[');
            vpack::ArrayIterator it(slice);
            while (it.valid()) {
                if (!it.isFirst()) {
                    _append(", ", 2);
                }
                _write_value(it.value());
                it.next();
            }
            _push(']');
            break;
        }
        case vpack::ValueType::Object: {
            _push('{');
            // The Dumper walks the index (dumpAttributesInIndexOrder) and translates keys with makeKey.
            vpack::ObjectIterator it(slice, false);
            while (it.valid()) {
                if (!it.isFirst()) {
                    _append(", ", 2);
                }
                auto current = *it;
                _write_value(current.key);
                _append(": ", 2);
                _write_value(current.value);
                it.next();
            }
            _push('}');
            break;
        }
        case vpack::ValueType::Double: {
            double v = slice.getDouble();
            if (std::isnan(v) || std::isinf(v)) {
                _write_with_dumper(slice);
                break;
            }
            // 32 bytes like the Dumper: fixed notation with a minus sign can pass 24.
            char buf[32];
            int n = vpack::fpconv_dtoa(v, buf);
            _append(buf, n);
            break;
        }
        case vpack::ValueType::UInt: {
            fmt::format_int f(slice.getUIntUnchecked());
            _append(f.data(), f.size());
            break;
        }
        case vpack::ValueType::Int: {
            fmt::format_int f(slice.getIntUnchecked());
            _append(f.data(), f.size());
            break;
        }
        case vpack::ValueType::SmallInt: {
            fmt::format_int f(slice.getSmallIntUnchecked());
            _append(f.data(), f.size());
            break;
        }
        case vpack::ValueType::String: {
            vpack::ValueLength len;
            const char* str = slice.getString(len);
            _write_string(reinterpret_cast<const uint8_t*>(str), len);
            break;
        }
        default:
            _write_with_dumper(slice);
            break;
        }
    }

    void _write_string(const uint8_t* p, size_t len) {
        // An escaped byte takes at most 6 bytes (\u00XX), plus the two quotes.
        _reserve(len * 6 + 2);
        char* d = _out->data() + _len;
        *d++ = '"';
        const uint8_t* e = p + len;
        while (p < e) {
            const uint8_t* run = p;
            while (p < e && kJsonTextBytes.kind[*p] == kPlain) {
                ++p;
            }
            if (p != run) {
                memcpy(d, run, p - run);
                d += p - run;
                if (p == e) {
                    break;
                }
            }
            uint8_t c = *p;
            switch (kJsonTextBytes.kind[c]) {
            case kEscape: {
                char esc = kJsonTextBytes.escape[c];
                *d++ = '\\';
                *d++ = esc;
                if (esc == 'u') {
                    static constexpr char kHex[] = "0123456789ABCDEF";
                    *d++ = '0';
                    *d++ = '0';
                    *d++ = kHex[c >> 4];
                    *d++ = kHex[c & 0xf];
                }
                ++p;
                break;
            }
            case kUtf8Lead2:
            case kUtf8Lead3:
            case kUtf8Lead4: {
                size_t n = kJsonTextBytes.kind[c] - kUtf8Lead2 + 2;
                if (static_cast<size_t>(e - p) < n) {
                    throw vpack::Exception(vpack::Exception::InvalidUtf8Sequence);
                }
                memcpy(d, p, n);
                d += n;
                p += n;
                break;
            }
            default:
                ++p;
                break;
            }
        }
        *d++ = '"';
        _len = d - _out->data();
    }

    void _write_with_dumper(const vpack::Slice& slice) {
        vpack::Options options = vpack::Options::Defaults;
        options.singleLinePrettyPrint = true;
        std::string text;
        vpack::StringSink sink(&text);
        vpack::Dumper dumper(&sink, &options);
        dumper.dump(slice);
        _append(text.data(), text.size());
    }

    void _reserve(size_t n) {
        if (_len + n > _out->size()) {
            raw::stl_string_resize_uninitialized(_out, std::max(_len + n, _out->size() * 2));
        }
    }

    void _append(const char* data, size_t n) {
        _reserve(n);
        memcpy(_out->data() + _len, data, n);
        _len += n;
    }

    void _push(char c) {
        _reserve(1);
        (*_out)[_len++] = c;
    }

    std::string* _out;
    size_t _len;
};

} // namespace

// NOTE: JsonValue must be a valid JSON, which means to_string should not fail
StatusOr<std::string> JsonValue::to_string() const {
    std::string result;
    RETURN_IF_ERROR(append_to_string(&result));
    return result;
}

void append_vpack_json_text(const vpack::Slice& slice, std::string* out) {
    JsonTextWriter writer(out);
    writer.write(slice);
    writer.finish();
}

Status JsonValue::append_to_string(std::string* out) const {
    if (binary_.empty() || to_vslice().type() == vpack::ValueType::None) {
        return Status::OK();
    }
    size_t old_size = out->size();
    auto st = callVPack<bool>([this, out]() {
        append_vpack_json_text(to_vslice(), out);
        return true;
    });
    if (!st.ok()) {
        out->resize(old_size);
        return st.status();
    }
    return Status::OK();
}

std::string JsonValue::to_string_uncheck() const {
    auto res = to_string();
    if (res.ok()) {
        return res.value();
    } else {
        return "";
    }
}

vpack::Slice JsonValue::to_vslice() const {
    return vpack::Slice((const uint8_t*)binary_.data());
}

static inline int cmpDouble(double left, double right) {
    if (std::isless(left, right)) {
        return -1;
    } else if (std::isgreater(left, right)) {
        return 1;
    }
    return 0;
}

static inline int cmpInt128(int128_t left, int128_t right) {
    if (left < right) {
        return -1;
    } else if (left > right) {
        return 1;
    }
    return 0;
}

// Widen any vpack integer encoding to int128_t.
//
// vpack keeps unsigned integers in a UInt encoding of their own, which reaches 2^64-1 and so does not
// fit in int64_t: Slice::getInt() throws Number out of range for such a value. sliceCompare() runs
// inside vectorized predicates that do not catch, so a throw there aborts the process instead of
// failing the query. int128_t holds the int64 and the uint64 range exactly, and the unchecked
// accessors are noexcept, which keeps the comparison total. This is the same widening the flat JSON
// writer already applies when it stores a UInt path as a LARGEINT sub-column.
static inline int128_t integerToInt128(const vpack::Slice& slice) {
    if (slice.isUInt()) {
        return static_cast<int128_t>(slice.getUIntUnchecked());
    }
    // Int and SmallInt, both signed and both within int64.
    return static_cast<int128_t>(slice.getIntUnchecked());
}

static int sliceCompare(const vpack::Slice& left, const vpack::Slice& right) {
    if (left.isObject() && right.isObject()) {
        for (auto it : vpack::ObjectIterator(left)) {
            auto sub = right.get(it.key.stringRef());
            if (!sub.isNone()) {
                int x = sliceCompare(it.value, sub);
                if (x != 0) {
                    return x;
                }
            } else {
                return 1;
            }
        }
        return left.length() - right.length();
    } else if (left.isArray() && right.isArray()) {
        if (left.length() != right.length()) {
            return left.length() - right.length();
        }
        for (size_t i = 0; i < left.length(); i++) {
            auto left_item = left.at(i);
            auto right_item = right.at(i);
            int x = sliceCompare(left_item, right_item);
            if (x != 0) {
                return x;
            }
        }
        return 0;
    } else if (vpack::valueTypeGroup(left.type()) == vpack::valueTypeGroup(right.type())) {
        // 1. type are exactly same
        // 2. type are both number, but could smallInt/Int/Double
        if (left.type() == right.type()) {
            switch (left.type()) {
            case vpack::ValueType::Bool:
                return left.getBool() - right.getBool();
            case vpack::ValueType::SmallInt:
            case vpack::ValueType::Int:
            case vpack::ValueType::UInt:
                return cmpInt128(integerToInt128(left), integerToInt128(right));
            case vpack::ValueType::Double: {
                return cmpDouble(left.getDouble(), right.getDouble());
            }
            case vpack::ValueType::String:
                return left.stringRef().compare(right.stringRef());
            default:
                // other types like illegal, none, min, max are considered equal
                return 0;
            }
        } else if (left.isInteger() && right.isInteger()) {
            // Mixed integer encodings, so one side may be an UInt above int64 max while the other is
            // negative. int128_t orders every such pair without a conversion that can throw.
            return cmpInt128(integerToInt128(left), integerToInt128(right));
        } else {
            // mixed number encodings (Int vs UInt, integer vs Double)
            return cmpDouble(left.getNumericValue<double>(), right.getNumericValue<double>());
        }
    } else {
        if (left.type() == vpack::ValueType::MinKey) {
            return -1;
        }
        if (right.type() == vpack::ValueType::MinKey) {
            return 1;
        }
        if (left.type() == vpack::ValueType::MaxKey) {
            return 1;
        }
        if (right.type() == vpack::ValueType::MaxKey) {
            return -1;
        }
        return (int)left.type() - (int)right.type();
    }
    return 0;
}

int JsonValue::compare(const JsonValue& rhs) const {
    auto left = to_vslice();
    auto right = rhs.to_vslice();
    return sliceCompare(left, right);
}

int JsonValue::compare(const Slice& lhs, const Slice& rhs) {
    vpack::Slice ls;
    if (lhs.size > 0) {
        ls = vpack::Slice((const uint8_t*)lhs.data);
    } else {
        ls = vpack::Slice::noneSlice();
    }
    vpack::Slice rs;
    if (rhs.size > 0) {
        rs = vpack::Slice((const uint8_t*)rhs.data);
    } else {
        rs = vpack::Slice::noneSlice();
    }

    return sliceCompare(ls, rs);
}

int JsonValue::compare(const VSlice& lhs, const VSlice& rhs) {
    return sliceCompare(lhs, rhs);
}

int64_t JsonValue::hash() const {
    return to_vslice().normalizedHash();
}

Slice JsonValue::get_slice() const {
    return Slice(binary_);
}

JsonType JsonValue::get_type() const {
    return fromVPackType(to_vslice().type());
}

StatusOr<bool> JsonValue::get_bool() const {
    return callVPack<bool>([this]() { return to_vslice().getBool(); });
}

StatusOr<int64_t> JsonValue::get_int() const {
    return callVPack<int64_t>([this]() { return to_vslice().getNumber<int64_t>(); });
}

StatusOr<uint64_t> JsonValue::get_uint() const {
    return callVPack<uint64_t>([this]() { return to_vslice().getNumber<uint64_t>(); });
}

StatusOr<double> JsonValue::get_double() const {
    return callVPack<double>([this]() { return to_vslice().getNumber<double>(); });
}

StatusOr<Slice> JsonValue::get_string() const {
    return callVPack<Slice>([this]() {
        vpack::ValueLength len;
        const char* str = to_vslice().getString(len);
        return Slice(str, len);
    });
}

StatusOr<JsonValue> JsonValue::get_obj(const std::string& key) const {
    return callVPack<JsonValue>([this, &key]() {
        auto ss = to_vslice().get(key);
        return JsonValue(ss);
    });
}

bool JsonValue::is_null() const {
    return to_vslice().isNull();
}

bool JsonValue::is_none() const {
    return to_vslice().isNone();
}

bool JsonValue::is_null_or_none() const {
    return is_null() || is_none();
}

bool JsonValue::is_invalid() const {
    return binary_.empty();
}

std::ostream& operator<<(std::ostream& os, const JsonValue& json) {
    return os << json.to_string_uncheck();
}

} //namespace starrocks
