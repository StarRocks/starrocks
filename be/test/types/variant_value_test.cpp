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

#include "types/variant_value.h"

#include <arrow/util/endian.h>
#include <gtest/gtest.h>

#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "base/time/timezone_utils.h"

namespace starrocks {
namespace {

std::string make_primitive_value(VariantType type, std::string_view payload = {}) {
    std::string value;
    value.reserve(1 + payload.size());
    value.push_back(static_cast<char>(static_cast<uint8_t>(type) << VariantValue::kValueHeaderBitShift));
    value.append(payload.data(), payload.size());
    return value;
}

std::string make_encoded_variant(std::string_view metadata, std::string_view value) {
    const uint32_t variant_size = static_cast<uint32_t>(metadata.size() + value.size());
    std::string encoded(sizeof(uint32_t) + variant_size, 0);
    std::memcpy(encoded.data(), &variant_size, sizeof(uint32_t));
    std::memcpy(encoded.data() + sizeof(uint32_t), metadata.data(), metadata.size());
    std::memcpy(encoded.data() + sizeof(uint32_t) + metadata.size(), value.data(), value.size());
    return encoded;
}

uint32_t decode_size_header(const uint8_t* bytes) {
    uint32_t size = 0;
    std::memcpy(&size, bytes, sizeof(uint32_t));
    return size;
}

} // namespace

TEST(VariantValueTest, ObjectFieldAtIndexPreservesExactExtentWithNonmonotonicOffsets) {
    const char metadata_bytes[] = {0x11, 2, 0, 1, 2, 'a', 'b'};
    // Field order is [a, b]; payload order is [b (null), a ("xyz")].
    const char value_bytes[] = {2, 2, 0, 1, 1, 0, 5, 0, 13, 'x', 'y', 'z'};
    VariantRowValue row(std::string_view(metadata_bytes, sizeof(metadata_bytes)),
                        std::string_view(value_bytes, sizeof(value_bytes)));
    const auto& value = row.get_value();
    auto a = value.get_object_field_at_index(0);
    auto b = value.get_object_field_at_index(1);
    ASSERT_TRUE(a.ok()) << a.status();
    ASSERT_TRUE(b.ok()) << b.status();
    EXPECT_EQ(std::string_view(value_bytes + 8, 4), a->raw());
    EXPECT_EQ(VariantValue::kEmptyValue, b->raw());

    auto a_by_key = value.get_object_by_key(row.get_metadata(), "a");
    auto b_by_key = value.get_object_by_key(row.get_metadata(), "b");
    ASSERT_TRUE(a_by_key.ok()) << a_by_key.status();
    ASSERT_TRUE(b_by_key.ok()) << b_by_key.status();
    EXPECT_EQ(a_by_key->raw(), a->raw());
    EXPECT_EQ(b_by_key->raw(), b->raw());
    EXPECT_FALSE(value.get_object_field_at_index(2).ok());
    EXPECT_FALSE(value.get_object_field_at_index(UINT32_MAX).ok());
}

TEST(VariantValueTest, ObjectFieldAtIndexRejectsInvalidInput) {
    struct TestCase {
        const char* description;
        std::string value;
    };
    const std::vector<TestCase> cases = {
            {"not an object", {0}},
            {"truncated object header", {2}},
            {"empty object", {2, 0, 0}},
            {"offset equals payload size", {2, 1, 0, 1, 1, 0}},
            {"offset exceeds payload size", {2, 1, 0, 2, 1, 0}},
            {"payload size exceeds buffer", {2, 1, 0, 0, 2, 0}},
            {"truncated short string", {2, 1, 0, 0, 1, 13}},
    };
    for (const auto& test : cases) {
        SCOPED_TRACE(test.description);
        EXPECT_FALSE(VariantValue(test.value).get_object_field_at_index(0).ok());
    }
}

TEST(VariantValueTest, BuildLookupIndexRejectsTruncatedMetadata) {
    // The offset table needs dict_size + 2 entries of one byte each, but the metadata ends right after the count.
    const char truncated_table[] = {0x11, 5, 0, 1, 2};
    VariantMetadata table_metadata(std::string_view(truncated_table, sizeof(truncated_table)));
    EXPECT_FALSE(table_metadata.ensure_lookup_index().ok());

    // A four-byte offset size does not even leave room for the dictionary count: no read may go past the end.
    const char truncated_header[] = {static_cast<char>(0xC1), 0, 0};
    VariantMetadata header_metadata(std::string_view(truncated_header, sizeof(truncated_header)));
    EXPECT_FALSE(header_metadata.ensure_lookup_index().ok());
}

TEST(VariantValueTest, ObjectFieldValuesMatchPerKeyLookup) {
    // Dictionary ["a","b","c","d"]; the object carries b and d only, in field order [b, d].
    const char metadata_bytes[] = {0x11, 4, 0, 1, 2, 3, 4, 'a', 'b', 'c', 'd'};
    const char value_bytes[] = {2, 2, 1, 3, 0, 2, 4, 5, 's', 5, 't'};
    VariantRowValue row(std::string_view(metadata_bytes, sizeof(metadata_bytes)),
                        std::string_view(value_bytes, sizeof(value_bytes)));
    const VariantMetadata& metadata = row.get_metadata();
    const std::vector<std::string_view> keys = {"d", "a", "b", "c"};
    std::vector<VariantValue> values;
    ASSERT_TRUE(row.get_value().get_object_field_values(metadata, keys, &values));
    ASSERT_EQ(keys.size(), values.size());

    const char s_value[] = {5, 's'};
    const char t_value[] = {5, 't'};
    EXPECT_EQ(std::string_view(t_value, 2), values[0].raw());
    EXPECT_EQ(VariantValue::kEmptyValue, values[1].raw());
    EXPECT_EQ(std::string_view(s_value, 2), values[2].raw());
    EXPECT_EQ(VariantValue::kEmptyValue, values[3].raw());

    // Every key must resolve exactly like the per-key lookup.
    for (size_t i = 0; i < keys.size(); i++) {
        SCOPED_TRACE(std::string(keys[i]));
        auto expected = row.get_value().get_object_by_key(metadata, keys[i]);
        ASSERT_TRUE(expected.ok()) << expected.status();
        EXPECT_EQ(expected->raw(), values[i].raw());
    }
}

TEST(VariantValueTest, ObjectFieldValuesRetryDuplicateDictionaryKeys) {
    // Dictionary ["a","b","b"] is not sorted-unique: "b" has two indexes and the object only carries the second
    // one, so the batched lookup has to retry from the next index the way get_object_by_key does.
    const char metadata_bytes[] = {0x01, 3, 0, 1, 2, 3, 'a', 'b', 'b'};
    // Fields: id 2 ("x"), id 0 ("y").
    const char value_bytes[] = {2, 2, 2, 0, 0, 2, 4, 5, 'x', 5, 'y'};
    VariantRowValue row(std::string_view(metadata_bytes, sizeof(metadata_bytes)),
                        std::string_view(value_bytes, sizeof(value_bytes)));
    const VariantMetadata& metadata = row.get_metadata();
    const std::vector<std::string_view> keys = {"a", "b", "missing"};
    std::vector<VariantValue> values;
    ASSERT_TRUE(row.get_value().get_object_field_values(metadata, keys, &values));

    const char y_value[] = {5, 'y'};
    const char x_value[] = {5, 'x'};
    EXPECT_EQ(std::string_view(y_value, 2), values[0].raw());
    EXPECT_EQ(std::string_view(x_value, 2), values[1].raw());
    EXPECT_EQ(VariantValue::kEmptyValue, values[2].raw());
    for (size_t i = 0; i < keys.size(); i++) {
        SCOPED_TRACE(std::string(keys[i]));
        auto expected = row.get_value().get_object_by_key(metadata, keys[i]);
        ASSERT_TRUE(expected.ok()) << expected.status();
        EXPECT_EQ(expected->raw(), values[i].raw());
    }
}

TEST(VariantValueTest, ObjectFieldValuesRejectNonObjectAndHandleEmptyObject) {
    const char metadata_bytes[] = {0x11, 1, 0, 1, 'a'};
    const char string_value[] = {5, 'x'};
    VariantRowValue scalar(std::string_view(metadata_bytes, sizeof(metadata_bytes)),
                           std::string_view(string_value, sizeof(string_value)));
    std::vector<VariantValue> values;
    EXPECT_FALSE(scalar.get_value().get_object_field_values(scalar.get_metadata(), {"a"}, &values));

    // An empty object has no field ids; every key is absent but the lookup still succeeds.
    const char empty_object[] = {2, 0, 0};
    VariantRowValue empty(std::string_view(metadata_bytes, sizeof(metadata_bytes)),
                          std::string_view(empty_object, sizeof(empty_object)));
    ASSERT_TRUE(empty.get_value().get_object_field_values(empty.get_metadata(), {"a"}, &values));
    ASSERT_EQ(1, values.size());
    EXPECT_EQ(VariantValue::kEmptyValue, values[0].raw());
}

TEST(VariantRowValueTest, CreateFromNullMetadataReturnsNullVariant) {
    auto row = VariantRowValue::create("", "");
    ASSERT_TRUE(row.ok());
    EXPECT_EQ(row->get_metadata().raw(), VariantMetadata::kEmptyMetadata);
    EXPECT_EQ(row->get_value().raw(), VariantValue::kEmptyValue);
}

TEST(VariantRowValueTest, CreateFromSliceParsesMetadataAndValue) {
    std::string value = make_primitive_value(VariantType::INT8, std::string(1, static_cast<char>(42)));
    std::string encoded = make_encoded_variant(VariantMetadata::kEmptyMetadata, value);

    auto row = VariantRowValue::create(Slice(encoded));
    ASSERT_TRUE(row.ok());
    EXPECT_EQ(row->get_metadata().raw(), VariantMetadata::kEmptyMetadata);
    EXPECT_EQ(row->get_value().raw(), value);
}

TEST(VariantRowValueTest, CreateFromSliceRejectsInvalidInput) {
    Slice null_data_slice(static_cast<const char*>(nullptr), sizeof(uint32_t));
    auto null_data = VariantRowValue::create(null_data_slice);
    ASSERT_FALSE(null_data.ok());
    EXPECT_TRUE(null_data.status().to_string().find("null data pointer") != std::string::npos);

    Slice short_slice("");
    auto short_data = VariantRowValue::create(short_slice);
    ASSERT_FALSE(short_data.ok());
    EXPECT_TRUE(short_data.status().to_string().find("too small") != std::string::npos);

    constexpr uint32_t oversized = VariantRowValue::kMaxVariantSize + 1;
    std::string oversized_header(sizeof(uint32_t), 0);
    std::memcpy(oversized_header.data(), &oversized, sizeof(uint32_t));
    auto too_large = VariantRowValue::create(Slice(oversized_header));
    ASSERT_FALSE(too_large.ok());
    EXPECT_TRUE(too_large.status().to_string().find("exceeds maximum limit") != std::string::npos);
}

TEST(VariantRowValueTest, ValidateMetadataRejectsInvalidHeader) {
    auto short_meta = VariantRowValue::validate_metadata(std::string_view("\x01\x00", 2));
    EXPECT_FALSE(short_meta.ok());

    const char v2_meta[] = {0x2, 0x0, 0x0};
    auto unsupported = VariantRowValue::validate_metadata(std::string_view(v2_meta, sizeof(v2_meta)));
    EXPECT_FALSE(unsupported.ok());
}

TEST(VariantRowValueTest, SerializeRoundTrip) {
    std::string value = make_primitive_value(VariantType::INT32, std::string_view("\x01\x00\x00\x00", 4));
    auto row = VariantRowValue::create(VariantMetadata::kEmptyMetadata, value);
    ASSERT_TRUE(row.ok());

    std::vector<uint8_t> buffer(row->serialize_size(), 0);
    size_t written = row->serialize(buffer.data());
    ASSERT_EQ(written, row->serialize_size());

    const uint32_t payload_size = decode_size_header(buffer.data());
    ASSERT_EQ(payload_size, VariantMetadata::kEmptyMetadata.size() + value.size());

    std::string encoded_expected = make_encoded_variant(VariantMetadata::kEmptyMetadata, value);
    std::string encoded_actual(reinterpret_cast<const char*>(buffer.data()), buffer.size());
    EXPECT_EQ(encoded_actual, encoded_expected);
}

TEST(VariantRowValueTest, SerializeDefaultVariantUsesCanonicalEmptyPayload) {
    VariantRowValue row;
    std::vector<uint8_t> buffer(row.serialize_size(), 0);
    size_t written = row.serialize(buffer.data());
    ASSERT_EQ(written, row.serialize_size());

    const uint32_t payload_size = decode_size_header(buffer.data());
    ASSERT_EQ(payload_size, VariantMetadata::kEmptyMetadata.size() + VariantValue::kEmptyValue.size());

    std::string payload(reinterpret_cast<const char*>(buffer.data() + sizeof(uint32_t)), payload_size);
    EXPECT_EQ(payload, std::string(VariantMetadata::kEmptyMetadata) + std::string(VariantValue::kEmptyValue));
}

TEST(VariantRowValueTest, CopyAndMoveKeepViewsCorrectlyBound) {
    std::string value = make_primitive_value(VariantType::INT16, std::string_view("\x39\x30", 2));
    VariantRowValue original(VariantMetadata::kEmptyMetadata, value);

    VariantRowValue copied(original);
    EXPECT_EQ(copied.get_metadata().raw(), original.get_metadata().raw());
    EXPECT_EQ(copied.get_value().raw(), original.get_value().raw());
    EXPECT_NE(copied.get_metadata().raw().data(), original.get_metadata().raw().data());
    EXPECT_NE(copied.get_value().raw().data(), original.get_value().raw().data());

    VariantRowValue moved(std::move(copied));
    EXPECT_EQ(moved.get_metadata().raw(), original.get_metadata().raw());
    EXPECT_EQ(moved.get_value().raw(), original.get_value().raw());
    EXPECT_EQ(copied.get_metadata().raw(), VariantMetadata::kEmptyMetadata);
    EXPECT_EQ(copied.get_value().raw(), VariantValue::kEmptyValue);
}

TEST(VariantRowValueTest, AssignmentOperatorsPreserveValueAndMovedFromState) {
    std::string src_value = make_primitive_value(VariantType::INT8, std::string(1, static_cast<char>(7)));
    VariantRowValue source(VariantMetadata::kEmptyMetadata, src_value);

    std::string dst_value = make_primitive_value(VariantType::INT8, std::string(1, static_cast<char>(9)));
    VariantRowValue destination(VariantMetadata::kEmptyMetadata, dst_value);

    destination = source;
    EXPECT_EQ(destination.get_metadata().raw(), source.get_metadata().raw());
    EXPECT_EQ(destination.get_value().raw(), source.get_value().raw());
    EXPECT_NE(destination.get_metadata().raw().data(), source.get_metadata().raw().data());

    VariantRowValue move_target(VariantMetadata::kEmptyMetadata, dst_value);
    move_target = std::move(source);
    EXPECT_EQ(move_target.get_value().raw(), src_value);
    EXPECT_EQ(source.get_metadata().raw(), VariantMetadata::kEmptyMetadata);
    EXPECT_EQ(source.get_value().raw(), VariantValue::kEmptyValue);
}

TEST(VariantRowValueTest, CompareOperatorsFollowRawOrdering) {
    std::string low_value = make_primitive_value(VariantType::INT8, std::string(1, static_cast<char>(1)));
    std::string high_value = make_primitive_value(VariantType::INT8, std::string(1, static_cast<char>(2)));

    VariantRowValue low(VariantMetadata::kEmptyMetadata, low_value);
    VariantRowValue high(VariantMetadata::kEmptyMetadata, high_value);

    EXPECT_LT(compare(low, high), 0);
    EXPECT_LE(compare(low, high), 0);
    EXPECT_GT(compare(high, low), 0);
    EXPECT_GE(compare(high, low), 0);
    EXPECT_NE(compare(low, high), 0);

    VariantRowValue low_copy(VariantMetadata::kEmptyMetadata, low_value);
    EXPECT_EQ(compare(low, low_copy), 0);
}

TEST(VariantRowValueTest, CompareUsesSemanticJsonEqualityAcrossDifferentNumericEncodings) {
    // Same semantic JSON number "2", but different binary encoding/type tags.
    std::string int8_value = make_primitive_value(VariantType::INT8, std::string(1, static_cast<char>(2)));
    std::string int16_value = make_primitive_value(VariantType::INT16, std::string_view("\x02\x00", 2));

    VariantRowValue int8_row(VariantMetadata::kEmptyMetadata, int8_value);
    VariantRowValue int16_row(VariantMetadata::kEmptyMetadata, int16_value);

    EXPECT_EQ(compare(int8_row, int16_row), 0);
    EXPECT_EQ(compare(int16_row, int8_row), 0);
    EXPECT_TRUE(int8_row == int16_row);
    EXPECT_FALSE(int8_row != int16_row);
}

TEST(VariantRowValueTest, ToJsonZonedTimestampOutsideNanosecondRange) {
    // 2500-01-01 00:00:00.5 UTC and 1500-01-01 00:00:00 UTC are valid values, but outside of what a clock in
    // nanoseconds holds (years 1677 to 2262).
    const auto to_json = [](int64_t micros) {
        std::string bytes(1 + sizeof(int64_t), '\0');
        bytes[0] = static_cast<char>(static_cast<uint8_t>(VariantType::TIMESTAMP_TZ) << 2);
        micros = arrow::bit_util::ToLittleEndian(micros);
        memcpy(bytes.data() + 1, &micros, sizeof(micros));
        VariantRowValue row(VariantMetadata::kEmptyMetadata, bytes);
        auto json = row.to_json(cctz::utc_time_zone());
        EXPECT_TRUE(json.ok()) << json.status();
        return json.value_or("");
    };
    EXPECT_EQ(R"("2500-01-01 00:00:00.5+00:00")", to_json(16725225600LL * 1000000 + 500000));
    EXPECT_EQ(R"("1500-01-01 00:00:00+00:00")", to_json(-14831769600LL * 1000000));
}

TEST(VariantRowValueTest, ToJsonMicrosecondTimestampsBeforeEpoch) {
    const auto to_json = [](VariantType type, int64_t micros) {
        std::string bytes(1 + sizeof(int64_t), '\0');
        bytes[0] = static_cast<char>(static_cast<uint8_t>(type) << 2);
        micros = arrow::bit_util::ToLittleEndian(micros);
        memcpy(bytes.data() + 1, &micros, sizeof(micros));
        VariantRowValue row(VariantMetadata::kEmptyMetadata, bytes);
        auto json = row.to_json(cctz::utc_time_zone());
        EXPECT_TRUE(json.ok()) << json.status();
        return json.value_or("");
    };
    // A fraction of a second before 1970 must not be split into a negative microsecond part.
    EXPECT_EQ(R"("1969-12-31 23:59:59.999999+00:00")", to_json(VariantType::TIMESTAMP_TZ, -1));
    EXPECT_EQ(R"("1969-12-31 23:59:59.999999")", to_json(VariantType::TIMESTAMP_NTZ, -1));
    EXPECT_EQ(R"("1969-12-31 23:59:58.5+00:00")", to_json(VariantType::TIMESTAMP_TZ, -1500000));
    EXPECT_EQ(R"("1969-12-31 23:59:59")", to_json(VariantType::TIMESTAMP_NTZ, -1000000));
    EXPECT_EQ(R"("1970-01-01 00:00:00.000001+00:00")", to_json(VariantType::TIMESTAMP_TZ, 1));
}

TEST(VariantRowValueTest, ToJsonNanosecondTimestamps) {
    const auto primitive = [](VariantType type, int64_t nanos) {
        std::string bytes(1 + sizeof(int64_t), '\0');
        bytes[0] = static_cast<char>(static_cast<uint8_t>(type) << 2);
        nanos = arrow::bit_util::ToLittleEndian(nanos);
        memcpy(bytes.data() + 1, &nanos, sizeof(nanos));
        return bytes;
    };
    cctz::time_zone shanghai;
    ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("Asia/Shanghai", shanghai));
    constexpr int64_t kNanos = 1735787045LL * 1000000000 + 123456789; // 2025-01-02 03:04:05.123456789 UTC
    const auto to_json = [&](VariantType type, int64_t nanos, const cctz::time_zone& zone) {
        const std::string bytes = primitive(type, nanos);
        VariantRowValue row(VariantMetadata::kEmptyMetadata, bytes);
        auto json = row.to_json(zone);
        EXPECT_TRUE(json.ok()) << json.status();
        return json.value_or("");
    };
    EXPECT_EQ(R"("2025-01-02 03:04:05.123456789+00:00")",
              to_json(VariantType::TIMESTAMP_TZ_NANOS, kNanos, cctz::utc_time_zone()));
    EXPECT_EQ(R"("2025-01-02 11:04:05.123456789+08:00")", to_json(VariantType::TIMESTAMP_TZ_NANOS, kNanos, shanghai));
    EXPECT_EQ(R"("2025-01-02 03:04:05.123456789")", to_json(VariantType::TIMESTAMP_NTZ_NANOS, kNanos, shanghai));
    EXPECT_EQ(R"("1969-12-31 23:59:59.999999999")", to_json(VariantType::TIMESTAMP_NTZ_NANOS, -1, shanghai));
    EXPECT_EQ(R"("2025-01-02 03:04:05+00:00")",
              to_json(VariantType::TIMESTAMP_TZ_NANOS, 1735787045LL * 1000000000, cctz::utc_time_zone()));
}

// FLOAT and DOUBLE print the shortest text that parses back to the same value, not max_digits10 digits.
TEST(VariantRowValueTest, ToJsonFloatingPointUsesShortestRoundTrip) {
    const auto to_json = [](VariantType type, const void* value, size_t size) {
        std::string bytes(1 + size, '\0');
        bytes[0] = static_cast<char>(static_cast<uint8_t>(type) << 2);
        memcpy(bytes.data() + 1, value, size); // little-endian host
        VariantRowValue row(VariantMetadata::kEmptyMetadata, bytes);
        auto json = row.to_json(cctz::utc_time_zone());
        EXPECT_TRUE(json.ok()) << json.status();
        return json.value_or("");
    };
    const auto double_json = [&](double d) { return to_json(VariantType::DOUBLE, &d, sizeof(d)); };
    const auto float_json = [&](float f) { return to_json(VariantType::FLOAT, &f, sizeof(f)); };

    EXPECT_EQ("1e+300", double_json(1e300));
    EXPECT_EQ("0.1", double_json(0.1));
    EXPECT_EQ("1.0000000000000002", double_json(1.0000000000000002));
    EXPECT_EQ("-2.5", double_json(-2.5));
    EXPECT_EQ("100.0", double_json(100.0));
    EXPECT_EQ("9007199254740992.0", double_json(9007199254740992.0));
    EXPECT_EQ("1.8446744073709552e+19", double_json(18446744073709551616.0));
    EXPECT_EQ("1e+17", double_json(1e17));
    EXPECT_EQ("10000000000000000.0", double_json(1e16));
    EXPECT_EQ("0.0001", double_json(1e-4));
    EXPECT_EQ("1e-05", double_json(1e-5));
    EXPECT_EQ("0.0", double_json(0.0));
    EXPECT_EQ("-0.0", double_json(-0.0));
    EXPECT_EQ("5e-324", double_json(std::numeric_limits<double>::denorm_min()));
    EXPECT_EQ("1.7976931348623157e+308", double_json(std::numeric_limits<double>::max()));
    EXPECT_EQ("null", double_json(std::numeric_limits<double>::quiet_NaN()));
    EXPECT_EQ("0.1", float_json(0.1f));
    EXPECT_EQ("3.4028235e+38", float_json(std::numeric_limits<float>::max()));
    EXPECT_EQ("1.0", float_json(1.0f));
    EXPECT_EQ("100000000.0", float_json(1e8f));
    EXPECT_EQ("1e+09", float_json(1e9f));
}

TEST(VariantMetadataTest, GetKeyRejectsTruncatedOffsetTable) {
    // The dictionary size says 255 keys, but the metadata has no offset table: reading key 254 must fail, not read past
    // the buffer.
    // The bytes sit in a heap buffer of exactly their size, so that ASAN sees any read past them.
    const char truncated_bytes[] = {'\x01', '\xff', '\x00'};
    const std::unique_ptr<char[]> truncated(new char[sizeof(truncated_bytes)]);
    memcpy(truncated.get(), truncated_bytes, sizeof(truncated_bytes));
    VariantMetadata truncated_metadata(std::string_view(truncated.get(), sizeof(truncated_bytes)));
    EXPECT_FALSE(truncated_metadata.get_key(254).ok());

    const std::string valid(
            "\x01\x01\x00\x05"
            "extra",
            9);
    VariantMetadata valid_metadata(valid);
    auto key = valid_metadata.get_key(0);
    ASSERT_TRUE(key.ok()) << key.status();
    EXPECT_EQ("extra", key.value());
}

TEST(VariantRowValueTest, ToJsonTime) {
    const auto to_json = [](int64_t micros) -> StatusOr<std::string> {
        std::string bytes(1 + sizeof(int64_t), '\0');
        bytes[0] = static_cast<char>(static_cast<uint8_t>(VariantType::TIME_NTZ) << 2);
        micros = arrow::bit_util::ToLittleEndian(micros);
        memcpy(bytes.data() + 1, &micros, sizeof(micros));
        VariantRowValue row(VariantMetadata::kEmptyMetadata, bytes);
        return row.to_json(cctz::utc_time_zone());
    };
    constexpr int64_t kHour = 3600LL * 1000000;
    EXPECT_EQ(R"("00:00:00")", to_json(0).value_or(""));
    EXPECT_EQ(R"("12:34:56")", to_json(12 * kHour + 34 * 60 * 1000000LL + 56 * 1000000LL).value_or(""));
    EXPECT_EQ(R"("01:02:03.5")", to_json(kHour + 2 * 60 * 1000000LL + 3 * 1000000LL + 500000).value_or(""));
    EXPECT_EQ(R"("23:59:59.999999")", to_json(24 * kHour - 1).value_or(""));
    EXPECT_FALSE(to_json(-1).ok());
    EXPECT_FALSE(to_json(24 * kHour).ok());
}

TEST(VariantRowValueTest, CompareFallbackToRawWhenToJsonFails) {
    // Valid metadata + unsupported variant type tag in value: to_json should fail
    // and compare should fallback to deterministic raw ordering.
    std::string value1;
    std::string value2;
    value1.push_back(static_cast<char>((63u << VariantValue::kValueHeaderBitShift)));
    value1.push_back(static_cast<char>(1));
    value2.push_back(static_cast<char>((63u << VariantValue::kValueHeaderBitShift)));
    value2.push_back(static_cast<char>(2));

    VariantRowValue row1(VariantMetadata::kEmptyMetadata, value1);
    VariantRowValue row2(VariantMetadata::kEmptyMetadata, value2);

    auto row1_json = row1.to_json();
    auto row2_json = row2.to_json();
    EXPECT_FALSE(row1_json.ok());
    EXPECT_FALSE(row2_json.ok());

    EXPECT_LT(compare(row1, row2), 0);
    EXPECT_GT(compare(row2, row1), 0);
}

} // namespace starrocks
