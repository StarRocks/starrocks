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

#include <chrono>
#include <cstdint>
#include <ostream>
#include <string>

#include "base/string/slice.h"
#include "base/types/uint24.h"
#include "types/time_types.h"

namespace starrocks {
class TimestampValue;

/**
 * POD class
 *
 * Support date type value without time, like "YYYY-dd-MM".
 * Implemented by Julian date (Julian date as the number of days
 * since the beginning of the Julian Period (January 1, 4713 BCE).)
 *
 */
class DateValue {
public:
    using type = JulianDate;

    inline static DateValue create(int year, int month, int day);

    inline static DateValue from_days_since_unix_epoch(int days_since_unix_epoch);

public:
    void from_date(int year, int month, int day);

    int32_t to_date_literal() const;

    int64_t to_unixtime() const;

    int32_t to_days_since_unix_epoch() const;

    void from_date_literal(int64_t date_literal);

    bool from_date_literal_with_check(int64_t date_literal);

    void from_mysql_date(uint64_t date);

    uint24_t to_mysql_date() const;

    bool from_string(const char* date_str, size_t len);

    // from_string() for everything but its "YYYY-MM-DD" fast path.
    bool from_string_general(const char* date_str, size_t len);

    // The "YYYY-MM-DD" fast path of from_string(); `str` has ten bytes.
    static bool parse_ten_byte_date(const char* str, JulianDate* julian);

    inline void to_date(int* year, int* month, int* day) const;

    bool get_weeks_of_year_with_cache(int* weeks) const;

    int get_week_of_year() const;
    /**
     * Get day of week.
     * @return
     *  - 0: Sunday
     *  - 1: Monday
     *  - 2: Tuesday
     *  - 3: Wednesday
     *  - 4: Thursday
     *  - 5: Friday
     *  - 6: Saturday
     */
    int weekday() const;

    void trunc_to_day();
    void trunc_to_month();
    void trunc_to_year();
    void trunc_to_week();
    void trunc_to_quarter();

    void set_end_of_month();
    void set_end_of_quarter();
    void set_end_of_year();

    bool is_valid() const;

    // date_valid function needs this method, for DateValue '0000-00-00', is_valid_non_strict returns true but
    // is_valid returns false.
    bool is_valid_non_strict() const;

    std::string month_name() const;

    std::string day_name() const;

    std::string to_string() const;

    // Formats into the provided buffer as "YYYY-MM-DD" (10 chars).
    // Returns the number of characters written (always 10) or -1 on error.
    int to_string(char* s, size_t n) const;

    static constexpr int max_string_length() { return 10; }

    JulianDate julian() const { return _julian; }

    // Convert to C++20 chrono sys_days for time arithmetic
    inline std::chrono::sys_days to_sys_days() const;

    template <TimeUnit UNIT>
    inline DateValue add(int count) const;

    inline operator TimestampValue() const;

    explicit operator int32_t() const { return _julian; }

public:
    static const DateValue MAX_DATE_VALUE;
    static const DateValue MIN_DATE_VALUE;

public:
    JulianDate _julian;
};

DateValue DateValue::create(int year, int month, int day) {
    DateValue dv;
    dv.from_date(year, month, day);
    return dv;
}

DateValue DateValue::from_days_since_unix_epoch(int days_since_unix_epoch) {
    DateValue dv;
    dv._julian = days_since_unix_epoch + date::UNIX_EPOCH_JULIAN;
    return dv;
}

inline void DateValue::from_date(int year, int month, int day) {
    _julian = date::from_date(year, month, day);
}

// Ten bytes shaped like "YYYY-MM-DD" (any non-digit as separator) are the common case and the first
// shape date::from_string_to_datetime() tries. Parse them inline with the same checks; returns false for
// anything else, including an invalid month or day, which the general parser then decides as before.
inline bool DateValue::parse_ten_byte_date(const char* str, JulianDate* julian) {
    const auto digit = [str](int i) { return static_cast<uint32_t>(static_cast<unsigned char>(str[i])) - '0'; };
    const uint32_t y0 = digit(0), y1 = digit(1), y2 = digit(2), y3 = digit(3);
    const uint32_t m0 = digit(5), m1 = digit(6), d0 = digit(8), d1 = digit(9);
    if (!(y0 <= 9 && y1 <= 9 && y2 <= 9 && y3 <= 9 && m0 <= 9 && m1 <= 9 && d0 <= 9 && d1 <= 9 && digit(4) > 9 &&
          digit(7) > 9)) {
        return false;
    }
    const int year = y0 * 1000 + y1 * 100 + y2 * 10 + y3;
    const int month = m0 * 10 + m1;
    const int day = d0 * 10 + d1;
    if (month < 1 || month > 12 || day < 1 || day > DAYS_IN_MONTH[date::is_leap(year)][month]) {
        return false;
    }
    *julian = date::from_date(year, month, day);
    return true;
}

inline bool DateValue::from_string(const char* date_str, size_t len) {
    if (len == 10 && parse_ten_byte_date(date_str, &_julian)) {
        return true;
    }
    return from_string_general(date_str, len);
}

inline int32_t DateValue::to_days_since_unix_epoch() const {
    return _julian - date::UNIX_EPOCH_JULIAN;
}

inline void DateValue::to_date(int* year, int* month, int* day) const {
    date::to_date_with_cache(_julian, year, month, day);
}

inline std::chrono::sys_days DateValue::to_sys_days() const {
    int year, month, day;
    to_date(&year, &month, &day);
    return std::chrono::sys_days{std::chrono::year_month_day{std::chrono::year{year},
                                                             std::chrono::month{static_cast<unsigned>(month)},
                                                             std::chrono::day{static_cast<unsigned>(day)}}};
}

template <TimeUnit UNIT>
DateValue DateValue::add(int count) const {
    return DateValue{date::add<UNIT>(_julian, count)};
}

inline bool operator==(const DateValue& lhs, const DateValue& rhs) {
    return lhs._julian == rhs._julian;
}

inline bool operator!=(const DateValue& lhs, const DateValue& rhs) {
    return lhs._julian != rhs._julian;
}

inline bool operator<=(const DateValue& lhs, const DateValue& rhs) {
    return lhs._julian <= rhs._julian;
}

inline bool operator<(const DateValue& lhs, const DateValue& rhs) {
    return lhs._julian < rhs._julian;
}

inline bool operator>=(const DateValue& lhs, const DateValue& rhs) {
    return lhs._julian >= rhs._julian;
}

inline bool operator>(const DateValue& lhs, const DateValue& rhs) {
    return lhs._julian > rhs._julian;
}

inline std::ostream& operator<<(std::ostream& os, const DateValue& value) {
    os << value.to_string();
    return os;
}
} // namespace starrocks

namespace std {
template <>
struct hash<starrocks::DateValue> {
    size_t operator()(const starrocks::DateValue& v) const { return std::hash<int32_t>()(v._julian); }
};

template <>
struct numeric_limits<starrocks::DateValue> {
public:
    static starrocks::DateValue min() { return starrocks::DateValue::MIN_DATE_VALUE; }
    static starrocks::DateValue max() { return starrocks::DateValue::MAX_DATE_VALUE; }

    // Must define the following static constants.
    static constexpr bool is_specialized = true;
    static constexpr bool is_integer = false;
    static constexpr bool is_signed = false;
};
} // namespace std
