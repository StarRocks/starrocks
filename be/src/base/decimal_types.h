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

#include <array>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

#include "base/types/int256.h"

namespace starrocks {

typedef __int128 int128_t;
typedef unsigned __int128 uint128_t;

template <typename T>
inline constexpr bool is_underlying_type_of_decimal = false;
template <>
inline constexpr bool is_underlying_type_of_decimal<int32_t> = true;
template <>
inline constexpr bool is_underlying_type_of_decimal<int64_t> = true;
template <>
inline constexpr bool is_underlying_type_of_decimal<int128_t> = true;
template <>
inline constexpr bool is_underlying_type_of_decimal<int256_t> = true;

template <typename T>
inline constexpr int decimal_precision_limit = -1;
template <>
inline constexpr int decimal_precision_limit<int32_t> = 9;
template <>
inline constexpr int decimal_precision_limit<int64_t> = 18;
template <>
inline constexpr int decimal_precision_limit<int128_t> = 38;
template <>
inline constexpr int decimal_precision_limit<int256_t> = 76;

template <typename T, int n>
struct EXP10 {
    using type = std::enable_if_t<is_underlying_type_of_decimal<T>, T>;
    static constexpr type value = EXP10<T, n - 1>::value * static_cast<type>(10);
};

template <typename T>
struct EXP10<T, 0> {
    using type = std::enable_if_t<is_underlying_type_of_decimal<T>, T>;
    static constexpr type value = static_cast<type>(1);
};

namespace decimal_internal {

template <typename T, int... Ns>
constexpr std::array<T, sizeof...(Ns)> make_exp10_table(std::integer_sequence<int, Ns...>) {
    return {EXP10<T, Ns>::value...};
}

// 10^0 .. 10^precision_limit, kept at namespace scope so that there is one copy in read-only data.
// A local `constexpr` array indexed at run time is rebuilt on the stack on every call (624 bytes for
// int128, 2464 for int256), which made each lookup cost a memcpy.
template <typename T>
inline constexpr auto exp10_table =
        make_exp10_table<T>(std::make_integer_sequence<int, decimal_precision_limit<T> + 1>{});

template <typename T>
inline constexpr T exp10(int n) {
    constexpr int max_n = decimal_precision_limit<T>;
    if (n < 0) {
        return exp10_table<T>[0];
    }
    if (n > max_n) {
        return exp10_table<T>[max_n];
    }
    return exp10_table<T>[n];
}

} // namespace decimal_internal

inline constexpr int32_t exp10_int32(int n) {
    return decimal_internal::exp10<int32_t>(n);
}

inline constexpr int64_t exp10_int64(int n) {
    return decimal_internal::exp10<int64_t>(n);
}

inline constexpr int128_t exp10_int128(int n) {
    return decimal_internal::exp10<int128_t>(n);
}

inline constexpr int256_t exp10_int256(int n) {
    return decimal_internal::exp10<int256_t>(n);
}

template <typename T>
inline constexpr T get_scale_factor(int n) {
    if constexpr (std::is_same_v<T, int32_t>)
        return exp10_int32(n);
    else if constexpr (std::is_same_v<T, int64_t>)
        return exp10_int64(n);
    else if constexpr (std::is_same_v<T, int128_t>)
        return exp10_int128(n);
    else if constexpr (std::is_same_v<T, int256_t>)
        return exp10_int256(n);
    else {
        static_assert(is_underlying_type_of_decimal<T>,
                      "Underlying type of decimal must be int32_t/int64_t/int128_t/int256_t");
        return T(0);
    }
}

template <typename T>
inline constexpr T get_max_decimal(int predision) {
    return get_scale_factor<T>(predision) - 1;
}

template <typename T>
inline constexpr T get_min_decimal(int predision) {
    return -get_max_decimal<T>(predision);
}

template <typename T>
inline constexpr T get_max_decimal() {
    return get_max_decimal<T>(decimal_precision_limit<T>);
}

template <typename T>
inline constexpr T get_min_decimal() {
    return -get_max_decimal<T>();
}

static const uint128_t UINT128_MAX = uint128_t(int128_t(-1L));
static const int128_t INT128_MAX = UINT128_MAX >> 1;
static const int128_t INT128_MIN = -INT128_MAX - 1;

template <typename T>
inline constexpr T get_max() {
    if constexpr (std::is_same_v<T, int128_t>) {
        return INT128_MAX;
    } else if constexpr (std::is_same_v<T, int256_t>) {
        return INT256_MAX;
    } else {
        return std::numeric_limits<T>::max();
    }
}

template <typename T>
inline constexpr T get_min() {
    if constexpr (std::is_same_v<T, int128_t>) {
        return INT128_MIN;
    } else if constexpr (std::is_same_v<T, int256_t>) {
        return INT256_MIN;
    } else {
        return std::numeric_limits<T>::lowest();
    }
}

template <typename T>
constexpr bool is_signed_integer =
        (std::is_integral_v<T> && std::is_signed_v<T>) || std::is_same_v<T, int128_t> || std::is_same_v<T, int256_t>;

template <typename T>
using DecimalType = std::enable_if_t<is_underlying_type_of_decimal<T>, T>;
template <typename T>
using FloatType = std::enable_if_t<std::is_floating_point_v<T>, T>;
template <typename T>
using IntegerType = std::enable_if_t<is_signed_integer<T>, T>;

} // namespace starrocks
