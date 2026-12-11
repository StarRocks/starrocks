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

#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/types/int96.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "formats/parquet/column_converter.h"
#include "formats/parquet/encoding_dict.h"
#include "formats/parquet/encoding_plain.h"
#include "formats/parquet/schema.h"
#include "formats/parquet/statistics_helper.h"
#include "formats/parquet/utils.h"
#include "types/type_descriptor.h"

namespace starrocks::parquet {

namespace {
constexpr int64_t SENTINEL_SECONDS = 253402300799LL;  // 9999-12-31 23:59:59 UTC
constexpr int64_t YEAR_0001_SECONDS = -62135596800LL; // 0001-01-01 00:00:00 UTC
constexpr int64_t YEAR_0000_SECONDS = -62167219200LL; // 0000-01-01 00:00:00 UTC
constexpr int64_t MICROS = 1000000;

ParquetField timestamp_micros_field(bool adjusted_to_utc) {
    ParquetField field;
    field.name = "c";
    field.physical_type = tparquet::Type::INT64;
    field.schema_element.__set_name("c");
    field.schema_element.__set_type(tparquet::Type::INT64);
    tparquet::TimeUnit unit;
    unit.__set_MICROS(tparquet::MicroSeconds());
    tparquet::TimestampType timestamp;
    timestamp.__set_isAdjustedToUTC(adjusted_to_utc);
    timestamp.__set_unit(unit);
    tparquet::LogicalType logical_type;
    logical_type.__set_TIMESTAMP(timestamp);
    field.schema_element.__set_logicalType(logical_type);
    return field;
}

ParquetField timestamp_millis_field() {
    ParquetField field = timestamp_micros_field(true);
    tparquet::TimeUnit unit;
    unit.__set_MILLIS(tparquet::MilliSeconds());
    field.schema_element.logicalType.TIMESTAMP.__set_unit(unit);
    return field;
}

ParquetField date_field() {
    ParquetField field;
    field.name = "c";
    field.physical_type = tparquet::Type::INT32;
    field.schema_element.__set_name("c");
    field.schema_element.__set_type(tparquet::Type::INT32);
    tparquet::LogicalType logical_type;
    logical_type.__set_DATE(tparquet::DateType());
    field.schema_element.__set_logicalType(logical_type);
    return field;
}

ParquetField int96_field() {
    ParquetField field;
    field.name = "c";
    field.physical_type = tparquet::Type::INT96;
    field.schema_element.__set_name("c");
    field.schema_element.__set_type(tparquet::Type::INT96);
    return field;
}

template <typename T>
StatusOr<std::vector<std::string>> convert(const ParquetField& field, const std::string& timezone,
                                           const std::vector<T>& raw, LogicalType logical_type = TYPE_DATETIME) {
    std::unique_ptr<ColumnConverter> converter;
    auto type = TypeDescriptor::from_logical_type(logical_type);
    RETURN_IF_ERROR(ColumnConverterFactory::create_converter(field, type, timezone, &converter));
    auto src = converter->create_src_column();
    src->append_numbers(raw.data(), raw.size() * sizeof(T));
    auto dst = ColumnHelper::create_column(type, true);
    RETURN_IF_ERROR(converter->convert(src.get(), dst.get()));
    std::vector<std::string> result;
    for (size_t i = 0; i < dst->size(); i++) {
        result.push_back(dst->debug_item(i));
    }
    return result;
}

int96_t int96_of(int64_t epoch_seconds) {
    int64_t days = epoch_seconds >= 0 ? epoch_seconds / 86400 : (epoch_seconds - 86399) / 86400;
    int96_t value;
    value.hi = static_cast<uint32_t>(2440588 + days); // Julian day number
    value.lo = static_cast<uint64_t>(epoch_seconds - days * 86400) * 1000000000ULL;
    return value;
}
} // namespace

// The open-ended sentinel 9999-12-31 23:59:59 UTC is in the year 10000 east of UTC, which StarRocks would show
// as a wrong value.
TEST(ColumnConverterDatetimeRangeTest, InstantPastYear9999InTheSessionZoneFails) {
    std::vector<int64_t> raw{SENTINEL_SECONDS * MICROS};
    ParquetField field = timestamp_micros_field(true);

    ASSIGN_OR_ABORT(auto utc, convert(field, "UTC", raw));
    EXPECT_EQ("9999-12-31 23:59:59", utc[0]);
    // West of UTC the value stays in range. A zone without DST, so the expected wall clock does not depend on how
    // offsets are resolved past 2262.
    ASSIGN_OR_ABORT(auto phoenix, convert(field, "America/Phoenix", raw));
    EXPECT_EQ("9999-12-31 16:59:59", phoenix[0]);

    auto shanghai = convert(field, "Asia/Shanghai", raw);
    ASSERT_FALSE(shanghai.ok());
    EXPECT_TRUE(shanghai.status().is_invalid_argument());
    std::string message(shanghai.status().message());
    EXPECT_NE(std::string::npos, message.find("9999-12-31 23:59:59 UTC is outside the years 0000-9999")) << message;
    EXPECT_NE(std::string::npos, message.find("Asia/Shanghai")) << message;
    EXPECT_NE(std::string::npos, message.find("SET time_zone = 'UTC'")) << message;
}

TEST(ColumnConverterDatetimeRangeTest, InstantBeforeYear0000InTheSessionZoneFails) {
    ParquetField field = timestamp_micros_field(true);
    // Year 0000 in Los Angeles is still a DATETIME.
    ASSERT_OK(convert(field, "America/Los_Angeles", std::vector<int64_t>{YEAR_0001_SECONDS * MICROS}).status());
    auto before = convert(field, "America/Los_Angeles", std::vector<int64_t>{YEAR_0000_SECONDS * MICROS});
    ASSERT_FALSE(before.ok());
    EXPECT_TRUE(before.status().is_invalid_argument());
}

TEST(ColumnConverterDatetimeRangeTest, ValueOutsideTheRangeInUtcHasNoUtcHint) {
    // 10000-01-01 00:00:00 UTC, which Spark can write.
    std::vector<int64_t> raw{(SENTINEL_SECONDS + 1) * MICROS};
    auto utc = convert(timestamp_micros_field(true), "UTC", raw);
    ASSERT_FALSE(utc.ok());
    std::string message(utc.status().message());
    EXPECT_EQ(std::string::npos, message.find("SET time_zone")) << message;

    auto ntz = convert(timestamp_micros_field(false), "Asia/Shanghai", raw);
    ASSERT_FALSE(ntz.ok());
    EXPECT_NE(std::string::npos, std::string(ntz.status().message()).find("TIMESTAMP_NTZ")) << ntz.status();
    // A timestamp_ntz is a wall clock: the session zone does not move it out of the range.
    ASSERT_OK(convert(timestamp_micros_field(false), "Asia/Shanghai", std::vector<int64_t>{SENTINEL_SECONDS * MICROS})
                      .status());
}

TEST(ColumnConverterDatetimeRangeTest, Int96InstantPastYear9999InTheSessionZoneFails) {
    std::vector<int96_t> raw{int96_of(SENTINEL_SECONDS)};
    ASSIGN_OR_ABORT(auto utc, convert(int96_field(), "UTC", raw));
    EXPECT_EQ("9999-12-31 23:59:59", utc[0]);

    auto shanghai = convert(int96_field(), "Asia/Shanghai", raw);
    ASSERT_FALSE(shanghai.ok());
    EXPECT_NE(std::string::npos, std::string(shanghai.status().message()).find("Asia/Shanghai")) << shanghai.status();
}

TEST(ColumnConverterDatetimeRangeTest, SubSecondEdgesAndFixedOffsets) {
    ParquetField field = timestamp_micros_field(true);
    // 9999-12-31 15:59:59.999999 UTC is the last microsecond of the year 9999 in +08:00.
    std::vector<int64_t> last{(SENTINEL_SECONDS - 8 * 3600) * MICROS + 999999};
    ASSIGN_OR_ABORT(auto in_range, convert(field, "+08:00", last));
    EXPECT_EQ("9999-12-31 23:59:59.999999", in_range[0]);
    EXPECT_FALSE(convert(field, "+08:00", std::vector<int64_t>{last[0] + 1}).ok());
    // A negative tick borrows a second before the check: 0000-01-01 00:00:00 minus 1 microsecond is out of range.
    EXPECT_TRUE(convert(field, "UTC", std::vector<int64_t>{YEAR_0000_SECONDS * MICROS}).ok());
    EXPECT_FALSE(convert(field, "UTC", std::vector<int64_t>{YEAR_0000_SECONDS * MICROS - 1}).ok());
    // A timestamp_ntz wall clock before the year 0000.
    EXPECT_FALSE(
            convert(timestamp_micros_field(false), "UTC", std::vector<int64_t>{YEAR_0000_SECONDS * MICROS - 1}).ok());
}

// The batch compare on ticks is exact for milliseconds as well, also with in-range values in the same batch.
TEST(ColumnConverterDatetimeRangeTest, MillisecondsPastYear9999InTheSessionZoneFail) {
    const int64_t last_millis = (SENTINEL_SECONDS - 8 * 3600) * 1000 + 999;
    ASSERT_OK(convert(timestamp_millis_field(), "Asia/Shanghai", std::vector<int64_t>{1704067200LL * 1000, last_millis})
                      .status());
    auto past = convert(timestamp_millis_field(), "Asia/Shanghai",
                        std::vector<int64_t>{1704067200LL * 1000, last_millis + 1});
    ASSERT_FALSE(past.ok());
    EXPECT_TRUE(past.status().is_invalid_argument()) << past.status();
}

// A bound outside the range fails to decode, so the zone-map filters do not prune with it: a timestamp_ntz past
// about the year 18,000 would wrap and sort its max below its min.
TEST(ColumnConverterDatetimeRangeTest, StatisticsBoundsOutsideTheRangeFail) {
    auto encode = [](int64_t micros) {
        std::string value(sizeof(micros), '\0');
        memcpy(value.data(), &micros, sizeof(micros));
        return value;
    };
    const auto type = TypeDescriptor::from_logical_type(TYPE_DATETIME);
    const ParquetField ntz = timestamp_micros_field(false);
    const int64_t year_20000_micros = 569000000000000000LL;
    auto in_range = ColumnHelper::create_column(type, true);
    ASSERT_OK(StatisticsHelper::decode_value_into_column(in_range, {encode(1622505600LL * MICROS)}, {false}, type, &ntz,
                                                         "UTC"));
    EXPECT_EQ("2021-06-01 00:00:00", in_range->debug_item(0));
    auto wrapped = ColumnHelper::create_column(type, true);
    EXPECT_FALSE(
            StatisticsHelper::decode_value_into_column(wrapped, {encode(year_20000_micros)}, {false}, type, &ntz, "UTC")
                    .ok());
    // The sentinel is past 9999 in the session zone.
    const ParquetField ltz = timestamp_micros_field(true);
    auto sentinel = ColumnHelper::create_column(type, true);
    EXPECT_FALSE(StatisticsHelper::decode_value_into_column(sentinel, {encode(SENTINEL_SECONDS * MICROS)}, {false},
                                                            type, &ltz, "Asia/Shanghai")
                         .ok());
    // DATE bounds.
    const auto date_type = TypeDescriptor::from_logical_type(TYPE_DATE);
    auto encode_days = [](int32_t days) {
        std::string value(sizeof(days), '\0');
        memcpy(value.data(), &days, sizeof(days));
        return value;
    };
    const ParquetField date = date_field();
    auto dates = ColumnHelper::create_column(date_type, true);
    EXPECT_FALSE(
            StatisticsHelper::decode_value_into_column(dates, {encode_days(2932897)}, {false}, date_type, &date, "UTC")
                    .ok());
}

// After type widening, older files of a timestamp_ntz column still hold DATEs.
TEST(ColumnConverterDatetimeRangeTest, DateReadAsTimestampOutsideTheRangeFails) {
    ASSIGN_OR_ABORT(auto edges, convert(date_field(), "Asia/Shanghai", std::vector<int32_t>{2932896, -719528}));
    EXPECT_EQ("9999-12-31 00:00:00", edges[0]);
    EXPECT_EQ("0000-01-01 00:00:00", edges[1]);
    for (int32_t days : {2932897, -719529}) {
        auto result = convert(date_field(), "UTC", std::vector<int32_t>{days});
        ASSERT_FALSE(result.ok()) << days;
        EXPECT_TRUE(result.status().is_invalid_argument()) << result.status();
    }
}

TEST(ColumnConverterDatetimeRangeTest, DateOutsideTheRangeFails) {
    // 9999-12-31 and 0000-01-01 are the last and first days StarRocks supports.
    ASSIGN_OR_ABORT(auto edges, convert(date_field(), "UTC", std::vector<int32_t>{2932896, -719528}, TYPE_DATE));
    EXPECT_EQ("9999-12-31", edges[0]);
    EXPECT_EQ("0000-01-01", edges[1]);
    for (int32_t days : {2932897, -719529}) {
        auto result = convert(date_field(), "UTC", std::vector<int32_t>{days}, TYPE_DATE);
        ASSERT_FALSE(result.ok()) << days;
        EXPECT_TRUE(result.status().is_invalid_argument()) << result.status();
    }
}

// Paired min / max bounds of an INT64 timestamp go through convert_min_max, which checks them as well.
TEST(ColumnConverterDatetimeRangeTest, MinMaxBoundsOutsideTheRangeFail) {
    auto encode = [](int64_t micros) {
        std::string value(sizeof(micros), '\0');
        memcpy(value.data(), &micros, sizeof(micros));
        return value;
    };
    const auto type = TypeDescriptor::from_logical_type(TYPE_DATETIME);
    const ParquetField ltz = timestamp_micros_field(true);
    const std::vector<std::string> min_values{encode(1704067200LL * MICROS)};
    const std::vector<std::string> max_values{encode(SENTINEL_SECONDS * MICROS)};
    auto min_column = ColumnHelper::create_column(type, true);
    auto max_column = ColumnHelper::create_column(type, true);
    ASSERT_OK(StatisticsHelper::decode_min_max_into_columns(min_column, max_column, min_values, max_values, {false},
                                                            type, &ltz, "UTC"));
    EXPECT_EQ("2024-01-01 00:00:00", min_column->debug_item(0));
    EXPECT_EQ("9999-12-31 23:59:59", max_column->debug_item(0));
    min_column = ColumnHelper::create_column(type, true);
    max_column = ColumnHelper::create_column(type, true);
    EXPECT_FALSE(StatisticsHelper::decode_min_max_into_columns(min_column, max_column, min_values, max_values, {false},
                                                               type, &ltz, "Asia/Shanghai")
                         .ok());
}

// Decodes DATE dictionary indexes as a column chunk page holds them (bit width, then RLE runs), with a dictionary of
// 2024-01-01 (index 0) and a day after 9999-12-31 (index 1).
struct DateDictPage {
    std::vector<int32_t> dict{19723, 3000000};
    PlainDecoder<int32_t> dict_decoder;
    faststring data;
    DictDecoder<int32_t> decoder;

    explicit DateDictPage(const std::vector<int32_t>& indexes) {
        faststring runs;
        RleEncoder<int32_t> encoder(&runs, 32);
        for (int32_t index : indexes) {
            encoder.Put(index);
        }
        encoder.Flush();
        data.resize(runs.length() + 1);
        data.data()[0] = 32;
        memcpy(data.data() + 1, runs.data(), runs.length());
    }

    Status init() {
        // Push a filter down whatever the dictionary size.
        decoder._dict_size_threshold = 0;
        RETURN_IF_ERROR(dict_decoder.set_data(
                Slice(reinterpret_cast<const char*>(dict.data()), dict.size() * sizeof(int32_t))));
        RETURN_IF_ERROR(decoder.set_data(Slice(data.data(), data.length())));
        return decoder.set_dict(8, dict.size(), &dict_decoder);
    }
};

// A row that a filter pushed down to the decoder excludes is not decoded, and its slot keeps whatever bytes were
// there. The converter runs on the whole batch before the excluded rows are dropped, so the decoder marks them NULL:
// neither those bytes nor an out-of-range value of an excluded row fail the read.
TEST(ColumnConverterDatetimeRangeTest, RowsExcludedByADecoderFilterAreNotChecked) {
    const auto type = TypeDescriptor::from_logical_type(TYPE_DATE);
    auto convert_page = [&](const Column* src) -> StatusOr<std::vector<std::string>> {
        std::unique_ptr<ColumnConverter> converter;
        RETURN_IF_ERROR(ColumnConverterFactory::create_converter(date_field(), type, "UTC", &converter));
        auto dst = ColumnHelper::create_column(type, true);
        RETURN_IF_ERROR(converter->convert(src, dst.get()));
        std::vector<std::string> result;
        for (size_t i = 0; i < dst->size(); i++) {
            result.push_back(dst->debug_item(i));
        }
        return result;
    };
    std::unique_ptr<ColumnConverter> converter;
    ASSERT_OK(ColumnConverterFactory::create_converter(date_field(), type, "UTC", &converter));

    {
        // No NULLs in the page.
        DateDictPage page({0, 1, 0, 1});
        ASSERT_OK(page.init());
        auto src = converter->create_src_column();
        std::vector<uint8_t> filter{1, 0, 1, 0};
        ASSERT_OK(page.decoder.next_batch(4, ColumnContentType::VALUE, src.get(), filter.data()));
        EXPECT_TRUE(src->is_null(1));
        EXPECT_TRUE(src->is_null(3));
        ASSIGN_OR_ABORT(auto values, convert_page(src.get()));
        EXPECT_EQ("2024-01-01", values[0]);
        EXPECT_EQ("2024-01-01", values[2]);
    }
    {
        // NULLs from the definition levels: rows 1 and 3. Rows 2 and 5 hold the out-of-range day and are excluded.
        DateDictPage page({0, 1, 0, 1});
        ASSERT_OK(page.init());
        NullInfos null_infos;
        null_infos.reset_with_capacity(6);
        const std::vector<uint8_t> nulls{0, 1, 0, 1, 0, 0};
        memcpy(null_infos.nulls_data(), nulls.data(), nulls.size());
        null_infos.num_nulls = 2;
        null_infos.num_ranges = 5;
        auto src = converter->create_src_column();
        std::vector<uint8_t> filter{1, 1, 0, 1, 1, 0};
        ASSERT_OK(
                page.decoder.next_batch_with_nulls(6, null_infos, ColumnContentType::VALUE, src.get(), filter.data()));
        for (int row : {1, 2, 3, 5}) {
            EXPECT_TRUE(src->is_null(row)) << row;
        }
        ASSIGN_OR_ABORT(auto values, convert_page(src.get()));
        EXPECT_EQ("2024-01-01", values[0]);
        EXPECT_EQ("2024-01-01", values[4]);
    }
    {
        // Without a filter the out-of-range day is read, and fails.
        DateDictPage page({0, 1});
        ASSERT_OK(page.init());
        auto src = converter->create_src_column();
        ASSERT_OK(page.decoder.next_batch(2, ColumnContentType::VALUE, src.get(), nullptr));
        EXPECT_FALSE(convert_page(src.get()).ok());
    }
}

TEST(ColumnConverterDatetimeRangeTest, NullsAndInRangeValuesConvert) {
    std::unique_ptr<ColumnConverter> converter;
    auto type = TypeDescriptor::from_logical_type(TYPE_DATETIME);
    ASSERT_OK(
            ColumnConverterFactory::create_converter(timestamp_micros_field(true), type, "Asia/Shanghai", &converter));
    auto src = converter->create_src_column();
    int64_t value = 1704067200LL * MICROS; // 2024-01-01 00:00:00 UTC
    src->append_numbers(&value, sizeof(value));
    src->append_nulls(1);
    auto dst = ColumnHelper::create_column(type, true);
    ASSERT_OK(converter->convert(src.get(), dst.get()));
    EXPECT_EQ("2024-01-01 08:00:00", dst->debug_item(0));
    EXPECT_TRUE(dst->is_null(1));
}

} // namespace starrocks::parquet
