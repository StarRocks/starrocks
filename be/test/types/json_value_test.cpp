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

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <gutil/strings/substitute.h>

#include <algorithm>
#include <cstring>
#include <cwctype>
#include <memory>
#include <random>
#include <string_view>
#include <tuple>
#include <vector>

#include "base/utility/defer_op.h"
#include "common/config_json_flat_fwd.h"
#include "types/json_parser.h"
#include "velocypack/vpack.h"

namespace starrocks {

TEST(JsonValueTest, Parse) {
    const std::string json_str = "{\"a\": 1}";

    JsonValue json_value;
    Status st = JsonValue::parse(json_str, &json_value);
    ASSERT_TRUE(st.ok());

    auto json = json_value.to_string();
    ASSERT_TRUE(json.ok());
    ASSERT_EQ(json_str, json.value());

    auto parsed = JsonValue::parse(json_str);
    ASSERT_TRUE(parsed.ok());
    ASSERT_EQ(json_str, parsed.value().to_string().value());

    Slice oversized;
    oversized.data = const_cast<char*>(json_str.data());
    oversized.size = kJSONLengthLimit + 1;
    auto oversized_json = JsonValue::parse_json_or_string(oversized);
    ASSERT_FALSE(oversized_json.ok());
}

// A deeply nested value used to overflow the recursive velocypack parser's stack and take the whole
// BE down with an unreportable signal. parse_json_or_string now rejects anything nested past the cap
// before it reaches the parser, so the same input fails cleanly instead of crashing.
TEST(JsonValueTest, ParseRejectsExcessiveNestingDepth) {
    // 100k levels is far past the cap and, before the fix, past the point the stack blows.
    const int deep = 100000;
    std::string deep_json = std::string(deep, '[') + std::string(deep, ']');
    auto res = JsonValue::parse_json_or_string(Slice(deep_json));
    ASSERT_FALSE(res.ok());
    ASSERT_EQ(TStatusCode::DATA_QUALITY_ERROR, res.status().code()) << res.status();

    // Comfortably over the cap is rejected too. The exact boundary depends on how velocypack counts
    // top-level nesting, so this stays a few levels past 1024 rather than testing off-by-one.
    std::string over = std::string(1100, '[') + std::string(1100, ']');
    ASSERT_FALSE(JsonValue::parse_json_or_string(Slice(over)).ok());
}

// The cap must not reject legitimately nested JSON, and brackets inside string literals must not
// count toward depth.
TEST(JsonValueTest, ParseAcceptsNestingWithinLimit) {
    // Nesting just under the cap parses fine.
    const int ok_depth = 999;
    std::string ok_json = std::string(ok_depth, '[') + std::string(ok_depth, ']');
    ASSERT_TRUE(JsonValue::parse_json_or_string(Slice(ok_json)).ok()) << "depth " << ok_depth;

    // A shallow value whose string content is full of brackets is not nesting.
    std::string bracket_string = R"(["]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]"])";
    ASSERT_TRUE(JsonValue::parse_json_or_string(Slice(bracket_string)).ok());
}

// The exact off-by-one that ParseRejectsExcessiveNestingDepth deliberately skips. With an explicit
// small cap, a document nested to exactly the cap parses, and one level deeper fails cleanly.
TEST(JsonValueTest, ParseNestingDepthExactBoundary) {
    const int32_t saved = config::json_max_parse_nesting_depth;
    DeferOp restore([&]() { config::json_max_parse_nesting_depth = saved; });

    const int cap = 8;
    config::json_max_parse_nesting_depth = cap;

    // Every array from the outermost to the innermost counts as one level, so a document with
    // exactly cap nested arrays sits right at the limit and parses.
    std::string at_cap = std::string(cap, '[') + std::string(cap, ']');
    ASSERT_TRUE(JsonValue::parse_json_or_string(Slice(at_cap)).ok()) << "depth " << cap;

    // One level deeper is rejected as a data-quality error rather than overflowing the stack.
    std::string over_cap = std::string(cap + 1, '[') + std::string(cap + 1, ']');
    auto res = JsonValue::parse_json_or_string(Slice(over_cap));
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_data_quality_error()) << res.status();
}

TEST(JsonValueTest, ParseInvalidJsonReportsVelocypackError) {
    // Invalid JSON must come back as a status (never an exception escaping parse()) and keep the
    // velocypack error message, whichever parser API is in use.
    struct Case {
        std::string input;
        std::string expected_message;
    };
    std::vector<Case> cases = {
            {R"({"a":1)", "Expecting ',' or '}'"},
            {R"({"a":1,)", "Expecting '\"' or '}'"},
            {R"([1,2)", "Expecting ',' or ']'"},
            {R"({"a" 1})", "Expecting ':'"},
            {R"("abc)", "Unfinished string"},
            {R"({"a":tru})", "Expecting 'true'"},
            {R"({"a":1} x)", "Expecting EOF"},
            {R"([1e999])", "Number out of range"},
            {std::string("[\"ctrl\x01char\"]"), "Unexpected control character"},
    };
    for (const auto& c : cases) {
        auto res = JsonValue::parse(c.input);
        ASSERT_FALSE(res.ok()) << c.input;
        ASSERT_EQ(TStatusCode::DATA_QUALITY_ERROR, res.status().code()) << res.status();
        ASSERT_NE(res.status().message().find(c.expected_message), std::string::npos)
                << c.input << " -> " << res.status();
    }
    // A prefix of a document is not accepted either, and valid documents still parse.
    std::string doc = R"({"id":42,"name":"x","tags":["a","b"],"nums":[1,2.5,-3e2],"obj":{"t":true,"n":null}})";
    for (size_t len = 1; len < doc.size(); ++len) {
        ASSERT_FALSE(JsonValue::parse(doc.substr(0, len)).ok()) << doc.substr(0, len);
    }
    ASSERT_TRUE(JsonValue::parse(doc).ok());
}

// What parse_json_or_string gives when each value gets a parser of its own.
static StatusOr<JsonValue> parse_with_fresh_parser(const std::string& src) {
    if (src.empty()) {
        return JsonValue(vpack::Slice::emptyStringSlice());
    }
    auto start = std::find_if_not(src.begin(), src.end(), [](char c) { return std::iswspace(c); });
    if (start == src.end() || (*start != '{' && *start != '[' && *start != '"')) {
        return JsonValue::from_string(Slice(src));
    }
    vpack::Exception error(vpack::Exception::InternalError);
    vpack::Options options = JsonValue::parse_options_from_config();
    auto b = vpack::Parser::tryFromJson(src.data(), src.size(), &error, &options);
    if (b == nullptr) {
        return Status::JsonFormatError(Slice(error.what()));
    }
    JsonValue res;
    res.assign(*b);
    return res;
}

static std::string_view binary_of(const JsonValue& value) {
    Slice slice = value.get_slice();
    return {slice.get_data(), slice.get_size()};
}

// The reused parser gives the same bytes, or the same error, as a fresh velocypack parser and as the one-shot
// JsonValue::parse_json_or_string.
static void expect_same_as_fresh_parser(JsonParser* parser, const std::string& input) {
    auto expected = parse_with_fresh_parser(input);
    auto actual = parser->parse_json_or_string(Slice(input));
    ASSERT_EQ(expected.ok(), actual.ok()) << input;
    if (expected.ok()) {
        ASSERT_EQ(binary_of(expected.value()), binary_of(actual.value())) << input;
    } else {
        ASSERT_EQ(expected.status().code(), actual.status().code()) << input;
        ASSERT_EQ(expected.status().message(), actual.status().message()) << input;
    }
    auto single = JsonValue::parse_json_or_string(Slice(input));
    ASSERT_EQ(actual.ok(), single.ok()) << input;
    if (single.ok()) {
        ASSERT_EQ(binary_of(actual.value()), binary_of(single.value())) << input;
    }
}

TEST(JsonParserTest, ReusedParserMatchesFreshParser) {
    std::vector<std::string> inputs = {
            "",
            " ",
            "abc",
            "  12",
            "true",
            "null",
            std::string(300, 'x'),
            "中文",
            R"({"id": 1, "name": "a", "tags": ["x", "yy"], "ok": true, "p": 1.5})",
            R"([1, -2, 3.25, 1e300, 18446744073709551615, -9223372036854775808])",
            R"(  {"b": 1, "a": {"c": [null, false, "\u00e9\n"]}})",
            R"("just a string")",
            R"({})",
            R"([])",
            R"({"a":1)",
            R"([1,2)",
            R"({"a" 1})",
            R"({"a":1} x)",
            R"([1e999])",
            std::string("[\"ctrl\x01char\"]"),
            std::string(JsonValue::max_nesting_depth() + 1, '['),
            std::string(JsonValue::max_nesting_depth(), '[') + std::string(JsonValue::max_nesting_depth(), ']'),
            "[" + std::string(5000, '7') + "]",
    };
    // Every prefix of a document: most are invalid, and each one follows a failed or a successful parse.
    std::string doc = R"({"id":42,"name":"x\"y","tags":["a","b"],"nums":[1,2.5,-3e2],"obj":{"t":true,"n":null}})";
    for (size_t len = 1; len <= doc.size(); ++len) {
        inputs.push_back(doc.substr(0, len));
    }

    JsonParser parser;
    for (int round = 0; round < 2; ++round) {
        for (const auto& input : inputs) {
            expect_same_as_fresh_parser(&parser, input);
        }
    }
}

namespace {

// Writes random JSON text: nested objects and arrays of many sizes, repeated keys, short and long strings with
// escapes, and numbers in every form the grammar allows, including ones near the limits of int64, uint64 and double.
class RandomJson {
public:
    explicit RandomJson(uint32_t seed) : _rng(seed) {}

    std::string document() {
        std::string out;
        if (pick(4) == 0) {
            array(&out, 0);
        } else {
            object(&out, 0);
        }
        return out;
    }

    // Changes a few bytes of a document, which makes most documents invalid in some way.
    std::string mutate(std::string doc) {
        static const char kBytes[] = "{}[]\",:.-+eE0123456789 \\u\t\n\x01\x7f\xc3\xa9\xff";
        int n = 1 + pick(3);
        for (int i = 0; i < n && !doc.empty(); ++i) {
            size_t pos = pick(doc.size());
            char c = kBytes[pick(sizeof(kBytes) - 1)];
            switch (pick(3)) {
            case 0:
                doc[pos] = c;
                break;
            case 1:
                doc.insert(doc.begin() + pos, c);
                break;
            default:
                doc.erase(pos, 1);
                break;
            }
        }
        return doc;
    }

private:
    size_t pick(size_t n) { return std::uniform_int_distribution<size_t>(0, n - 1)(_rng); }

    void space(std::string* out) {
        static const char* kSpaces[] = {"", "", "", " ", "\n", "\t ", "\r\n  "};
        out->append(kSpaces[pick(7)]);
    }

    void value(std::string* out, int depth) {
        size_t kind = pick(depth >= 4 ? 6 : 8);
        switch (kind) {
        case 0:
            out->append("null");
            break;
        case 1:
            out->append(pick(2) ? "true" : "false");
            break;
        case 2:
        case 3:
            number(out);
            break;
        case 4:
        case 5:
            string(out);
            break;
        case 6:
            array(out, depth + 1);
            break;
        default:
            object(out, depth + 1);
            break;
        }
    }

    void array(std::string* out, int depth) {
        out->push_back('[');
        size_t n = size(depth);
        bool same = pick(3) == 0;
        for (size_t i = 0; i < n; ++i) {
            if (i > 0) out->push_back(',');
            space(out);
            if (same) {
                // elements of one size, which velocypack stores without an index table
                out->append(std::to_string(100 + pick(100)));
            } else {
                value(out, depth);
            }
            space(out);
        }
        out->push_back(']');
    }

    void object(std::string* out, int depth) {
        out->push_back('{');
        size_t n = size(depth);
        for (size_t i = 0; i < n; ++i) {
            if (i > 0) out->push_back(',');
            space(out);
            if (pick(4) == 0) {
                out->append("\"k" + std::to_string(pick(3)) + "\"");
            } else {
                string(out);
            }
            space(out);
            out->push_back(':');
            space(out);
            value(out, depth);
        }
        out->push_back('}');
    }

    // Only the outermost container gets long, so a document stays small.
    size_t size(int depth) {
        switch (pick(10)) {
        case 0:
            return 0;
        case 1:
            return 1;
        case 2:
            return depth == 0 ? 40 + pick(300) : 2;
        default:
            return 2 + pick(depth == 0 ? 8 : 4);
        }
    }

    void string(std::string* out) {
        static const char* kPieces[] = {"a",       "b",        "Zz",           "key",     "\\\"",    "\\\\",
                                        "\\/",     "\\n",      "\\t",          "\\u00e9", "\\u4e2d", "\\ud83d\\ude00",
                                        "\\u0000", "\xc3\xa9", "\xe4\xb8\xad", " "};
        out->push_back('"');
        size_t n = pick(5) == 0 ? 60 + pick(100) : pick(6);
        for (size_t i = 0; i < n; ++i) {
            out->append(kPieces[pick(16)]);
        }
        out->push_back('"');
    }

    void number(std::string* out) {
        static const char* kSpecial[] = {"0",
                                         "-0",
                                         "9",
                                         "10",
                                         "-6",
                                         "-7",
                                         "127",
                                         "128",
                                         "-128",
                                         "-129",
                                         "255",
                                         "256",
                                         "65535",
                                         "65536",
                                         "-32769",
                                         "2147483648",
                                         "-2147483649",
                                         "9223372036854775807",
                                         "9223372036854775808",
                                         "-9223372036854775808",
                                         "-9223372036854775809",
                                         "18446744073709551615",
                                         "18446744073709551616",
                                         "123456789012345678901234567890",
                                         "0.0",
                                         "-0.0",
                                         "0.3",
                                         "1.5",
                                         "-2.25",
                                         "1e2",
                                         "1E+2",
                                         "1e-2",
                                         "-1.5e-300",
                                         "4.9e-324",
                                         "2.2250738585072014e-308",
                                         "1.7976931348623157e308",
                                         "1.7976931348623159e308",
                                         "1e308",
                                         "9e307",
                                         "1e309",
                                         "0.1234567890123456789012345",
                                         "123456789.123456789"};
        if (pick(3) == 0) {
            out->append(kSpecial[pick(sizeof(kSpecial) / sizeof(kSpecial[0]))]);
            return;
        }
        if (pick(2)) out->push_back('-');
        out->append(std::to_string(pick(2) ? pick(10) : pick(1000000000)));
        if (pick(2)) {
            out->push_back('.');
            out->append(std::to_string(pick(1000000)));
        }
        if (pick(4) == 0) {
            out->push_back(pick(2) ? 'e' : 'E');
            if (pick(2)) out->push_back(pick(2) ? '-' : '+');
            out->append(std::to_string(pick(40)));
        }
    }

    std::mt19937 _rng;
};

} // namespace

// Random documents, valid and mutated, give the bytes or the error of the velocypack parser.
TEST(JsonParserTest, RandomDocumentsMatchFreshParser) {
    RandomJson gen(20261229);
    JsonParser parser;
    for (int i = 0; i < 20000; ++i) {
        std::string doc = gen.document();
        ASSERT_NO_FATAL_FAILURE(expect_same_as_fresh_parser(&parser, doc));
        ASSERT_NO_FATAL_FAILURE(expect_same_as_fresh_parser(&parser, gen.mutate(doc)));
    }
}

// Containers whose offsets need 2, 4 or more bytes, and strings past the short string length.
TEST(JsonParserTest, LargeDocumentsMatchFreshParser) {
    JsonParser parser;
    for (size_t n : {100, 300, 5000, 70000}) {
        std::string arr = "[";
        std::string obj = "{";
        std::string mixed = "[";
        for (size_t i = 0; i < n; ++i) {
            if (i > 0) {
                arr += ",";
                obj += ",";
                mixed += ",";
            }
            arr += std::to_string(i);
            obj += "\"key" + std::to_string(n - i) + "\":" + std::to_string(i * 7);
            mixed += (i % 3 == 0) ? "\"" + std::string(i % 200, 'x') + "\"" : std::to_string(i * 1.5);
        }
        arr += "]";
        obj += "}";
        mixed += "]";
        ASSERT_NO_FATAL_FAILURE(expect_same_as_fresh_parser(&parser, arr));
        ASSERT_NO_FATAL_FAILURE(expect_same_as_fresh_parser(&parser, obj));
        ASSERT_NO_FATAL_FAILURE(expect_same_as_fresh_parser(&parser, mixed));
    }
}

// Nesting at and past the configured limit is accepted or rejected as the velocypack parser does.
TEST(JsonParserTest, NestingLimitMatchesFreshParser) {
    int32_t old_depth = config::json_max_parse_nesting_depth;
    DeferOp restore([&] { config::json_max_parse_nesting_depth = old_depth; });
    for (int32_t limit : {3, 1024, 2000}) {
        config::json_max_parse_nesting_depth = limit;
        JsonParser parser;
        for (int depth : {limit - 1, limit, limit + 1}) {
            ASSERT_NO_FATAL_FAILURE(
                    expect_same_as_fresh_parser(&parser, std::string(depth, '[') + std::string(depth, ']')));
            std::string obj;
            for (int i = 0; i < depth; ++i) obj += "{\"a\":";
            obj += "1" + std::string(depth, '}');
            ASSERT_NO_FATAL_FAILURE(expect_same_as_fresh_parser(&parser, obj));
        }
    }
}

TEST(JsonValueTest, ToString) {
    auto maybe_json = JsonValue::parse(R"( {"a": "a"} )");
    ASSERT_TRUE(maybe_json.ok());
    EXPECT_EQ(R"({"a": "a"})", maybe_json.value().to_string().value());

    maybe_json = JsonValue::parse(R"( {"a": "\"a\""} )");
    ASSERT_TRUE(maybe_json.ok());
    EXPECT_EQ(R"({"a": "\"a\""})", maybe_json.value().to_string().value());

    auto str_json = JsonValue::from_string("a");
    EXPECT_EQ(R"("a")", str_json.to_string().value());

    auto quoted = JsonValue::from_string("\"a\"");
    EXPECT_EQ(R"("\"a\"")", quoted.to_string().value());
}

TEST(JsonValueTest, Build) {
    JsonValue null_json = JsonValue::from_null();
    ASSERT_EQ(0, null_json.compare(JsonValue::from_null()));
    ASSERT_EQ(JsonType::JSON_NULL, null_json.get_type());
    ASSERT_TRUE(null_json.is_null());
    ASSERT_EQ("null", null_json.to_string().value());

    JsonValue int_json = JsonValue::from_int(1024);
    ASSERT_EQ(JsonType::JSON_NUMBER, int_json.get_type());
    ASSERT_EQ(1024, int_json.get_int().value());
    ASSERT_EQ("1024", int_json.to_string().value());

    JsonValue uint_json = JsonValue::from_uint((uint64_t)1024);
    ASSERT_EQ(JsonType::JSON_NUMBER, uint_json.get_type());
    ASSERT_EQ((uint64_t)1024, uint_json.get_uint().value());
    ASSERT_EQ("1024", uint_json.to_string().value());

    JsonValue double_json = JsonValue::from_double(1.23);
    ASSERT_EQ(JsonType::JSON_NUMBER, double_json.get_type());
    ASSERT_DOUBLE_EQ(1.23, double_json.get_double().value());
    ASSERT_EQ("1.23", double_json.to_string().value());

    JsonValue bool_json = JsonValue::from_bool(true);
    ASSERT_EQ(JsonType::JSON_BOOL, bool_json.get_type());
    ASSERT_EQ(true, bool_json.get_bool().value());
    ASSERT_EQ("true", bool_json.to_string().value());

    JsonValue str_json = JsonValue::from_string("hehe");
    ASSERT_EQ(JsonType::JSON_STRING, str_json.get_type());
    ASSERT_EQ("hehe", str_json.get_string().value());
    ASSERT_EQ("\"hehe\"", str_json.to_string().value());
}

TEST(JsonValueTest, Accessor) {
    JsonValue json = JsonValue::parse("{\"a\": 1}").value();

    Slice slice = json.get_slice();
    JsonValue from_slice(slice);
    ASSERT_EQ(0, json.compare(from_slice));

    JsonValue::VSlice vslice = json.to_vslice();
    JsonValue from_vslice(vslice);
    ASSERT_EQ(0, json.compare(from_vslice));
}

TEST(JsonValueTest, Compare) {
    std::vector<JsonValue> values;
    values.push_back(JsonValue::parse(R"({"a": false})").value());
    values.push_back(JsonValue::parse(R"({"a": true})").value());
    values.push_back(JsonValue::parse(R"({"a": {"b": 1}})").value());
    values.push_back(JsonValue::parse(R"({"a": {"b": 2}})").value());
    values.push_back(JsonValue::parse(R"({"a": "a"})").value());
    values.push_back(JsonValue::parse(R"({"a": "b"})").value());
    values.push_back(JsonValue::parse(R"({"a": 1.0})").value());
    values.push_back(JsonValue::parse(R"({"a": 2.0})").value());
    values.push_back(JsonValue::parse(R"({"a": 3})").value());
    values.push_back(JsonValue::parse(R"({"a": 4})").value());

    EXPECT_LT(values[0], values[1]);
    EXPECT_LT(values[2], values[3]);
    EXPECT_LT(values[4], values[5]);
    EXPECT_LT(values[6], values[7]);
    EXPECT_LT(values[8], values[9]);
}

TEST(JsonValueTest, CompareLargeIntegerArrays) {
    auto small = JsonValue::parse("[1]").value();
    auto large = JsonValue::parse("[9223372036854775807]").value();
    EXPECT_LT(small.compare(large), 0);

    auto neg_small = JsonValue::parse("[-1]").value();
    auto neg_large = JsonValue::parse("[-9223372036854775808]").value();
    EXPECT_GT(neg_small.compare(neg_large), 0);
}

TEST(JsonValueTest, CompareUnsignedIntegersAboveInt64Max) {
    // Numbers above INT64_MAX are stored as UInt. Comparing them used to call Slice::getInt(), which throws
    // NumberOutOfRange, so the comparison escaped as an exception instead of returning an order. Bare scalars
    // parse as strings, hence the arrays and objects.
    auto v = [](const char* json) { return JsonValue::parse(json).value(); };
    auto max_int64 = v("[9223372036854775807]");
    auto two_pow_63 = v("[9223372036854775808]");
    auto max_uint64 = v("[18446744073709551615]");
    auto max_uint64_minus_1 = v("[18446744073709551614]");

    // same encoding (UInt vs UInt): exact
    EXPECT_GT(two_pow_63.compare(max_int64), 0);
    EXPECT_LT(max_int64.compare(two_pow_63), 0);
    EXPECT_GT(max_uint64.compare(max_uint64_minus_1), 0);
    EXPECT_EQ(max_uint64.compare(v("[18446744073709551615]")), 0);
    EXPECT_GT(v("[18446744073709551615]").compare(v("[1]")), 0);

    // mixed encodings: negative Int vs large UInt, integer vs double
    EXPECT_LT(v("[-1]").compare(max_uint64), 0);
    EXPECT_LT(v("[-9223372036854775808]").compare(two_pow_63), 0);
    EXPECT_GT(max_uint64.compare(v("[1.0e19]")), 0);
    EXPECT_LT(two_pow_63.compare(v("[1.0e19]")), 0);
    EXPECT_EQ(v("[10]").compare(v("[10.0]")), 0);

    // nested inside objects, as produced by json_query on real documents
    auto big_obj = v(R"({"a": 18446744073709551615})");
    auto mid_obj = v(R"({"a": 9223372036854775808})");
    EXPECT_GT(big_obj.compare(mid_obj), 0);
    EXPECT_LT(mid_obj.compare(big_obj), 0);
    EXPECT_EQ(big_obj.compare(v(R"({"a": 18446744073709551615})")), 0);

    // the same values through the predicate operators
    EXPECT_TRUE(big_obj > mid_obj);
    EXPECT_FALSE(big_obj < mid_obj);
    EXPECT_TRUE(big_obj == v(R"({"a": 18446744073709551615})"));
}

TEST(JsonValueTest, Hash) {
    JsonValue x = JsonValue::parse(R"({"a": 1, "b": 2})").value();
    JsonValue y = JsonValue::parse(R"({"b": 2, "a": 1})").value();
    ASSERT_EQ(x.hash(), y.hash());
}

TEST(JsonValueTest, FmtFormat) {
    JsonValue json = JsonValue::parse("1").value();
    std::string str = fmt::format("{}", json);
    ASSERT_EQ("\"1\"", str);
}

class JsonConvertTestFixture : public ::testing::TestWithParam<std::tuple<std::string>> {};

TEST_P(JsonConvertTestFixture, ConvertFromSimdjson) {
    using namespace simdjson;

    const std::string input = std::get<0>(GetParam());
    ondemand::parser parser;
    padded_string json_str(input);
    ondemand::document doc = parser.iterate(json_str);
    ondemand::object obj = doc.get_object();

    auto maybe_json = JsonValue::from_simdjson(&obj);
    ASSERT_TRUE(maybe_json.ok()) << maybe_json.status().code_as_string() << ": " << maybe_json.status().message();
    ASSERT_EQ(input, maybe_json.value().to_string_uncheck());
}

INSTANTIATE_TEST_SUITE_P(JsonConvertTest, JsonConvertTestFixture,
                         ::testing::Values(std::make_tuple(R"({"a": 1})"), std::make_tuple(R"({"a": null})"),
                                           std::make_tuple(R"({"a": ""})"), std::make_tuple(R"({"a": "x"})"),
                                           std::make_tuple(R"({"a": [1, 2, 3]})"),
                                           std::make_tuple(R"({"a": {"b": 1}})"),
                                           std::make_tuple(R"({"a": 18446744073709551615})"),
                                           std::make_tuple(R"({"a": {"": ""}})"), std::make_tuple(R"({"a": []})")));

TEST(JsonValueTest, ConvertFromSimdjsonBigInteger) {
    using namespace simdjson;
    ondemand::parser parser;

    auto big_integer_str = R"({"a": 10000000000000000000000000000000000000000})"_padded;
    ondemand::document big_integer_doc = parser.iterate(big_integer_str);
    ondemand::object big_integer_obj = big_integer_doc.get_object();
    auto big_integer_json = JsonValue::from_simdjson(&big_integer_obj);
    ASSERT_TRUE(big_integer_json.ok());

    auto double_str = R"({"a": 10000000000000000000000000000000000000000.0})"_padded;
    ondemand::document double_doc = parser.iterate(double_str);
    ondemand::object double_obj = double_doc.get_object();
    auto double_json = JsonValue::from_simdjson(&double_obj);
    ASSERT_TRUE(double_json.ok());

    ASSERT_EQ(double_json.value().to_string_uncheck(), big_integer_json.value().to_string_uncheck());

    padded_string double_overflow_str = strings::Substitute("{\"a\":$0}", std::string(400, '1'));
    ondemand::document double_overflow_doc = parser.iterate(double_overflow_str);
    ondemand::object double_overflow_obj = double_overflow_doc.get_object();
    auto double_overflow_json = JsonValue::from_simdjson(&double_overflow_obj);
    ASSERT_FALSE(double_overflow_json.ok());
}

namespace {
// Build an EXACT-size buffer (new char[capacity], so ASAN's redzone sits precisely at the end)
// holding `json` at the front, with every byte set to a non-NUL, non-whitespace filler and NO
// trailing NUL. This mirrors the stream-load path, where the JSON lives in a fixed-size buffer
// allocated without simdjson padding, so the bytes after the value are not NUL. A strlen on an
// unbounded raw pointer would read past the end of such a buffer; ASAN turns that read into a test
// failure. std::vector is intentionally avoided: it may over-allocate, leaving an uninitialized
// tail that could hold an early NUL and mask the overflow.
std::unique_ptr<char[]> make_unterminated_buffer(const std::string& json, size_t capacity) {
    auto buf = std::make_unique<char[]>(capacity);
    std::memset(buf.get(), 'A', capacity);
    std::memcpy(buf.get(), json.data(), json.size());
    return buf;
}
} // namespace

// A JSON string whose escape sequence is invalid: it is structurally well-formed (so parsing and
// field lookup succeed) but throws simdjson_error when the value is materialized during conversion,
// which drives the DataQualityError path that constructs the error message from the raw JSON.
TEST(JsonValueTest, ConvertFromSimdjsonErrorValueBounded) {
    using namespace simdjson;
    const std::string json = R"({"a": "\p"})";
    const size_t capacity = json.size() + SIMDJSON_PADDING + 32;
    auto buf = make_unterminated_buffer(json, capacity);

    ondemand::parser parser;
    ondemand::document doc = parser.iterate(padded_string_view(buf.get(), json.size(), capacity));
    ondemand::value val = doc.find_field("a");

    auto maybe_json = JsonValue::from_simdjson(&val);
    ASSERT_FALSE(maybe_json.ok());
    ASSERT_TRUE(maybe_json.status().is_data_quality_error());
}

TEST(JsonValueTest, ConvertFromSimdjsonErrorObjectBounded) {
    using namespace simdjson;
    const std::string json = R"({"a": "\p"})";
    const size_t capacity = json.size() + SIMDJSON_PADDING + 32;
    auto buf = make_unterminated_buffer(json, capacity);

    ondemand::parser parser;
    ondemand::document doc = parser.iterate(padded_string_view(buf.get(), json.size(), capacity));
    ondemand::object obj = doc.get_object();

    auto maybe_json = JsonValue::from_simdjson(&obj);
    ASSERT_FALSE(maybe_json.ok());
    ASSERT_TRUE(maybe_json.status().is_data_quality_error());
}

// A MALFORMED document that simdjson's lazy stage-1 parse still accepts: the ROOT object is closed
// (so doc.get_object() succeeds) but it contains an unclosed nested array. Conversion throws while
// materializing the invalid-escape string, and then object::raw_json() must consume() the broken
// structure, hits the unmatched array, and returns an error. The fix must not let that error throw a
// second exception out of the catch: assert nothing escapes and a DataQualityError is returned. This
// exercises the object overload's raw_json() error-guard branch. (A missing ROOT brace instead would
// make doc.get_object() throw INCOMPLETE_ARRAY_OR_OBJECT before conversion runs, never reaching it.)
TEST(JsonValueTest, ConvertFromSimdjsonErrorMalformedObjectBounded) {
    using namespace simdjson;
    const std::string json = R"({"a":["\p"})"; // JSON bytes: {"a":["\p"} — nested array left unclosed
    const size_t capacity = json.size() + SIMDJSON_PADDING + 32;
    auto buf = make_unterminated_buffer(json, capacity);

    ondemand::parser parser;
    ondemand::document doc = parser.iterate(padded_string_view(buf.get(), json.size(), capacity));
    ondemand::object obj = doc.get_object();

    auto maybe_json = JsonValue::from_simdjson(&obj);
    ASSERT_FALSE(maybe_json.ok());
    ASSERT_TRUE(maybe_json.status().is_data_quality_error());
}

// A JSON document nested past json_max_parse_nesting_depth must be rejected on the native simdjson
// ingest path (from_simdjson -> SimdJsonConverter), the same as parse_json, instead of recursing
// once per level. The converter builds a vpack::Builder directly and never runs vpack::Parser, so it
// needs its own depth guard driven by the same config.
TEST(JsonValueTest, ConvertFromSimdjsonRejectsExcessiveNestingDepth) {
    using namespace simdjson;
    const int32_t saved = config::json_max_parse_nesting_depth;
    DeferOp restore([&]() { config::json_max_parse_nesting_depth = saved; });

    // 20 levels of nested objects: well within simdjson's own limit, but past the configured cap of 5.
    std::string deep = "1";
    for (int i = 0; i < 20; ++i) {
        deep = std::string(R"({"a":)") + deep + "}";
    }

    config::json_max_parse_nesting_depth = 5;
    {
        ondemand::parser parser;
        padded_string json_str(deep);
        ondemand::document doc = parser.iterate(json_str);
        ondemand::object obj = doc.get_object();
        auto res = JsonValue::from_simdjson(&obj);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_data_quality_error()) << res.status();
    }

    // Raising the cap above the input depth lets the same document convert successfully.
    config::json_max_parse_nesting_depth = 100;
    {
        ondemand::parser parser;
        padded_string json_str(deep);
        ondemand::document doc = parser.iterate(json_str);
        ondemand::object obj = doc.get_object();
        ASSERT_TRUE(JsonValue::from_simdjson(&obj).ok());
    }
}

} // namespace starrocks
