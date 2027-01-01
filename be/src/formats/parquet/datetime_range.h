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

#include <cctz/time_zone.h>

#include <cstdint>
#include <string>

#include "common/status.h"
#include "gutil/strings/substitute.h"

namespace starrocks::parquet {

// The DATE / DATETIME range of StarRocks, years 0000-9999. A Parquet value outside it fails the read: it can't be
// represented and would otherwise be read as a wrong value.
inline constexpr int64_t DATETIME_MIN_EPOCH_SECONDS = -62167219200LL; // 0000-01-01 00:00:00
inline constexpr int64_t DATETIME_MAX_EPOCH_SECONDS = 253402300799LL; // 9999-12-31 23:59:59

inline constexpr int32_t DATE_MIN_EPOCH_DAYS = -719528; // 0000-01-01
inline constexpr int32_t DATE_MAX_EPOCH_DAYS = 2932896; // 9999-12-31

inline bool datetime_out_of_range(int64_t local_seconds) {
    return local_seconds < DATETIME_MIN_EPOCH_SECONDS || local_seconds > DATETIME_MAX_EPOCH_SECONDS;
}

inline bool date_out_of_range(int64_t epoch_days) {
    return epoch_days < DATE_MIN_EPOCH_DAYS || epoch_days > DATE_MAX_EPOCH_DAYS;
}

// epoch_days: the value's days since 1970-01-01; as_datetime: read for a DATETIME column.
inline Status date_out_of_range_error(int64_t epoch_days, bool as_datetime) {
    return Status::InvalidArgument(strings::Substitute(
            "Parquet DATE value $0 days after 1970-01-01$1 is outside the years 0000-9999 that StarRocks supports; "
            "leave the column out of the query",
            epoch_days, as_datetime ? ", read as DATETIME," : ""));
}

// seconds: the value's seconds since 1970-01-01, UTC for an instant, else its wall clock.
inline Status datetime_out_of_range_error(int64_t seconds, bool instant, const std::string& timezone) {
    std::string value = cctz::format("%Y-%m-%d %H:%M:%S", cctz::time_point<cctz::seconds>(cctz::seconds(seconds)),
                                     cctz::utc_time_zone());
    if (!instant) {
        return Status::InvalidArgument(strings::Substitute(
                "Parquet TIMESTAMP_NTZ value $0 is outside the years 0000-9999 that StarRocks supports; leave the "
                "column out of the query",
                value));
    }
    std::string hint = datetime_out_of_range(seconds)
                               ? "leave the column out of the query"
                               : "read it with SET time_zone = 'UTC', or leave the column out of the query";
    return Status::InvalidArgument(strings::Substitute(
            "Parquet TIMESTAMP value $0 UTC is outside the years 0000-9999 that StarRocks supports in the session "
            "time zone $1; $2",
            value, timezone, hint));
}

} // namespace starrocks::parquet
