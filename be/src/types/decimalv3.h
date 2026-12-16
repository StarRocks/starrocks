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

#include <fmt/format.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <type_traits>

#include "base/container/raw_container.h"
#include "base/decimal_types.h"
#include "base/string/string_parser.hpp"
#include "base/utility/guard.h"
#include "types/integer_overflow_arithmetics.h"

typedef unsigned __int128 uint128_t;

namespace starrocks {
TYPE_GUARD(Decimal32Guard, is_decimal32, int32_t)
TYPE_GUARD(Decimal64Guard, is_decimal64, int64_t)
TYPE_GUARD(Decimal128Guard, is_decimal128, int128_t)
TYPE_GUARD(Decimal256Guard, is_decimal256, int256_t)
TYPE_GUARD(DecimalGuard, is_decimal, int32_t, int64_t, int128_t, int256_t)

template <typename ST>
struct unsigned_type {
    using type = typename std::make_unsigned<ST>::type;
};
template <>
struct unsigned_type<int128_t> {
    using type = uint128_t;
};
// On macOS with libc++, std::make_unsigned cannot be specialized for user types.
// Provide an explicit mapping for int256_t to itself, which is sufficient for
// decimal operations that only require absolute value and arithmetic.
template <>
struct unsigned_type<int256_t> {
    using type = int256_t;
};

template <typename T, bool check_overflow>
class DecimalV3Arithmetics {
public:
    using Type = std::enable_if_t<starrocks::is_underlying_type_of_decimal<T>, T>;
    static inline bool add(Type const& a, Type const& b, Type* c) {
        if (check_overflow) {
            return add_overflow(a, b, c);
        } else {
            *c = a + b;
            return false;
        }
    }

    static inline bool sub(Type const& a, Type const& b, Type* c) {
        if constexpr (check_overflow) {
            return sub_overflow(a, b, c);
        } else {
            *c = a - b;
            return false;
        }
    }

    static inline bool mul(Type const& a, Type const& b, Type* c) {
        if constexpr (check_overflow) {
            return mul_overflow(a, b, c);
        } else {
            *c = a * b;
            return false;
        }
    }

    // check divide-by-zero before calling div and mod
    static inline bool div(Type const& a, Type const& b, Type* c) {
        *c = a / b;
        return false;
    }

    // check divide-by-zero before calling div and mod
    static inline bool div_round(Type const& a, Type const& b, Type* c) {
        *c = a / b;
        Type r = a % b;
        // case 1: |b| is odd. if [|b|/2] < |r|, then add carry; otherwise add 0.
        // case 2: |b| is even. if [|b|/2] <= |r|, then add carry; otherwise add 0. here
        // [b/2] == r means round half to up.
        // carry depends on sign of a^b.
        Type carry = ((a ^ b) >> (sizeof(Type) * 8 - 1)) | 1;
        bool need_carry = false;
        if constexpr (std::is_same_v<Type, int128_t>) {
            uint128_t abs_b = abs_as_uint128(b);
            uint128_t abs_r = abs_as_uint128(r);
            need_carry = ((abs_b >> 1) + (abs_b & 1)) <= abs_r;
        } else if constexpr (std::is_same_v<Type, int256_t>) {
            Type abs_b = starrocks::abs(b);
            Type abs_r = starrocks::abs(r);
            need_carry = ((abs_b >> 1) + (abs_b & 1)) <= abs_r;
        } else {
            Type abs_b = std::abs(b);
            Type abs_r = std::abs(r);
            need_carry = ((abs_b >> 1) + (abs_b & 1)) <= abs_r;
        }
        *c += carry & -Type(need_carry);
        return false;
    }

    static inline bool mod(Type const& a, Type const& b, Type* c) {
        *c = a % b;
        return false;
    }
};

enum DecimalRoundRule {
    ROUND_HALF_UP,
    ROUND_HALF_EVEN,
    ROUND_FLOOR,
    ROUND_CEILING,
    ROUND_TRUNCATE,
};

class DecimalV3Cast {
public:
    // Whether an unscaled value has more digits than `precision`. A decimal's storage type holds more than its
    // precision (a DECIMAL32 holds 2147483647, ten digits, where DECIMAL(9, s) holds nine), so the casts that
    // check the storage type's range alone give a DECIMAL(5, 2) 1000.00.
    template <typename T>
    static inline bool exceeds_precision(T value, int precision) {
        const T limit = get_scale_factor<T>(precision);
        return value >= limit || value <= -limit;
    }

    template <typename T>
    static inline bool from_string(DecimalType<T>* value, int precision, int scale, const char* s, size_t n) {
        StringParser::ParseResult result = StringParser::PARSE_SUCCESS;
        *value = StringParser::string_to_decimal<T>(s, n, precision, scale, &result);
        return result == StringParser::PARSE_FAILURE || result == StringParser::PARSE_OVERFLOW;
    }

    // If a decimal string is too large so that it can not be represented in decimal, then try to convert it into
    // double value, and the double value shall be greater than the integer part of max decimal or less than the
    // integer part of min decimal, in such situations, (max decimal + 1) and (min decimal - 1) are final result
    // respectively. this function is used in `IN` predicates and for the purpose that convert sets of decimal
    // strings into valid decimal values, in these scenarios, that overflow values are handled as max + 1 or min - 1
    // values is accepted.
    template <typename T>
    static inline bool from_string_with_overflow_allowed(DecimalType<T>* value, int scale, const char* s, size_t n) {
        StringParser::ParseResult result = StringParser::PARSE_SUCCESS;
        *value = StringParser::string_to_decimal<T>(s, n, decimal_precision_limit<T>, scale, &result);
        if (UNLIKELY(StringParser::PARSE_FAILURE == result)) {
            return true;
        }
        if (UNLIKELY(StringParser::PARSE_OVERFLOW == result)) {
            auto double_value = StringParser::string_to_float<double>(s, n, &result);
            if (result != StringParser::PARSE_SUCCESS) {
                return true;
            }
            const auto max_integer = get_scale_factor<T>(decimal_precision_limit<T> - scale);
            const auto min_integer = -max_integer;
            if (double_value >= max_integer) {
                *value = get_scale_factor<T>(decimal_precision_limit<T>);
            } else if (double_value <= min_integer) {
                *value = -get_scale_factor<T>(decimal_precision_limit<T>);
            } else {
                return true;
            }
        }
        return false;
    }

    // The longest string to_string() writes for a value of ST: a sign, one digit more than the
    // precision limit (the widest value of ST), a decimal point and a leading 0 before it.
    template <typename ST>
    static constexpr size_t to_string_max_len = decimal_precision_limit<ST> + 4;

    // Writes `value` with `scale` decimals to `buf`, which must have room for to_string_max_len<ST>
    // chars, and returns the length written.
    template <typename ST>
    static inline size_t to_string(DecimalType<ST> const& value, int precision, int scale, char* buf) {
        using T = typename unsigned_type<ST>::type;
        char* p = buf;
        T abs_value;
        if constexpr (std::is_same_v<ST, int256_t>) {
            abs_value = value;
            if (value < 0) {
                // Special handling for INT256_MIN to avoid double negative signs
                if (value == INT256_MIN) {
                    static constexpr std::string_view kMin =
                            "-57896044618658097711785492504343953926634992332820282019728792003956564819968";
                    memcpy(buf, kMin.data(), kMin.size());
                    return kMin.size();
                }
                abs_value = -value;
                *p++ = '-';
            }
        } else {
            abs_value = static_cast<T>(value);
            if (value < 0) {
                abs_value = T(0) - abs_value;
                *p++ = '-';
            }
            // Most values fit in 64 bits whatever the type, and so does 10^scale up to 18.
            if (abs_value <= std::numeric_limits<uint64_t>::max() && scale <= 18) {
                return write_uint64_decimal(static_cast<uint64_t>(abs_value), scale, p) - buf;
            }
        }
        return write_decimal<ST>(abs_value, scale, p) - buf;
    }

    template <typename ST>
    static inline std::string to_string(DecimalType<ST> const& value, int precision, int scale) {
        std::string s;
        raw::make_room(&s, to_string_max_len<ST>);
        s.resize(to_string<ST>(value, precision, scale, s.data()));
        return s;
    }

    template <typename T>
    static constexpr T float_lower_overflow_indicator = std::numeric_limits<T>::max();
    template <typename T>
    static constexpr T float_upper_overflow_indicator = std::numeric_limits<T>::min();

    template <typename From, typename To>
    static inline bool from_float(FloatType<From> value, DecimalType<To> const& scale_factor,
                                  DecimalType<To>* dec_value) {
        return from_float_with_double_scale_factor<From, To>(value, static_cast<double>(scale_factor), dec_value);
    }

    // For a loop, which converts the scale factor once: that is a slow function call for an int256_t.
    template <typename From, typename To>
    static inline bool from_float_with_double_scale_factor(FloatType<From> value, double scale_factor,
                                                           DecimalType<To>* dec_value) {
        double delta = value >= 0 ? 0.5 : -0.5; // go to the nearest integer
        // Round the product on its own: GCC fuses `a * b + c` into an FMA even across statements.
        double scaled = scale_factor * static_cast<double>(value);
#if __has_builtin(__builtin_assoc_barrier)
        scaled = __builtin_assoc_barrier(scaled);
#endif
        if constexpr (is_decimal128<To> || is_decimal256<To>) {
            // CPUs have no instruction that converts a double to int128 or int256, so static_cast<To> calls a function.
            // Most values fit in int64, which is one instruction. NaN is not below the limit and takes the slow path.
            if (LIKELY(std::abs(scaled + delta) < 0x1p63)) {
                *dec_value = static_cast<int64_t>(scaled + delta);
                return false;
            }
        }
        *dec_value = static_cast<To>(scaled + delta);
        if constexpr (is_decimal32<To> || is_decimal64<To>) {
            // Depending on the compiler implement, std::numeric_limits<T>::max() or std::numeric_limits<T>::max() both could be returned,
            // when overflow is happenning in casting.

            // With GCC-10.3.0, the cast on aarch64 uses fcvtzs instruction, behaving as "carries all overflows to the output precision’s largest finite number with the sign of the result before rounding".
            // (https://developer.arm.com/documentation/ddi0487/latest)

            // Meanwhile, the cast on x86_64 uses cvttsd2siq instruction, behaving as "the indefinite integer value (80000000H) is returned".
            // (https://www.felixcloutier.com/x86/cvttsd2si)
            return (*dec_value == float_lower_overflow_indicator<To>) ||
                   (*dec_value == float_upper_overflow_indicator<To>);
        } else if constexpr (is_decimal128<To> || is_decimal256<To>) {
            // std::abs(value)<1.0 -> 0: Acceptable
            // std::abs(value)>=1.0 -> 0 or different sign: Overflow!!
            // NaN: Overflow!! Every comparison with NaN is false, so `!(x < 1)` lets it in while `x >= 1` would not.
            // An early return for NaN at the top of this function makes the cast loop about 50% slower.
            return !(std::abs(value) < From(1)) &&
                   (*dec_value == To(0) || ((value < From(0)) ^ (*dec_value < To(0))) || std::isnan(value));
        } else {
            static_assert(is_decimal<To>, "invalid decimal type");
        }
    }

    template <typename From, typename To, bool check_overflow>
    static inline bool scale_up(IntegerType<From> from_value, DecimalType<To> const& scale_factor,
                                DecimalType<To>* dec_value) {
        if constexpr (check_overflow) {
            auto overflow =
                    DecimalV3Arithmetics<To, check_overflow>::mul(static_cast<To>(from_value), scale_factor, dec_value);
            if constexpr (sizeof(From) <= sizeof(To)) {
                return overflow;
            } else {
                static constexpr auto max_value = static_cast<From>(get_max<To>());
                static constexpr auto min_value = static_cast<From>(get_min<To>());
                return overflow || from_value > max_value || from_value < min_value;
            }
        } else {
            *dec_value = static_cast<To>(from_value * scale_factor);
            return false;
        }
    }

    template <typename From, typename To>
    static inline bool to_float(DecimalType<From> const& value, DecimalType<From> const& scale_factor,
                                FloatType<To>* to_value) {
        *to_value = static_cast<To>(static_cast<double>(value) / static_cast<double>(scale_factor));
        return false;
    }

    template <typename From, typename To, bool check_overflow>
    static inline bool scale_down(DecimalType<From> const& value, DecimalType<From> const& scale_factor,
                                  IntegerType<To>* to_value) {
        if constexpr (check_overflow) {
            From quotient;
            DecimalV3Arithmetics<From, check_overflow>::div(value, scale_factor, &quotient);
            *to_value = static_cast<To>(quotient);
            if constexpr (sizeof(From) <= sizeof(To)) {
                return false;
            } else {
                static constexpr auto max_value = static_cast<From>(get_max<To>());
                static constexpr auto min_value = static_cast<From>(get_min<To>());
                return quotient > max_value || quotient < min_value;
            }
        } else {
            *to_value = static_cast<To>(value / scale_factor);
            return false;
        }
    }

    template <typename From, DecimalRoundRule rule, bool check_overflow>
    static inline bool round_quotient(const DecimalType<From>& carry, DecimalType<From>& quotient,
                                      DecimalType<From> const& divisor, DecimalType<From> const& remainder) {
        bool need_round = false;

        if constexpr (rule == ROUND_HALF_UP || rule == ROUND_HALF_EVEN) {
            //TODO(by satanson): ROUND_HALF_UP is different from ROUND_HALF_EVEN
            auto abs_remainder = (remainder >= 0) ? remainder : -remainder;
            need_round = abs_remainder >= (divisor >> 1);
        } else if constexpr (rule == ROUND_FLOOR) {
            need_round = remainder > 0 && quotient > 0;
        } else if constexpr (rule == ROUND_CEILING) {
            need_round = remainder < 0 && quotient < 0;
        } else {
            // do nothing here
        }
        if (need_round) {
            return DecimalV3Arithmetics<From, check_overflow>::add(quotient, carry, &quotient);
        } else {
            return false;
        }
    }

    template <typename From, typename To, DecimalRoundRule rule, bool check_overflow>
    static inline bool scale_down_round(DecimalType<From> const& value, DecimalType<From> const& scale_factor,
                                        IntegerType<To>* to_value) {
        if (UNLIKELY(scale_factor == 1)) {
            return to_decimal_trivial<From, To, check_overflow>(value, to_value);
        }

        From quotient, remainder;
        bool overflow;

        // if value < 0, then carry = -1; otherwise, carry = 1.
        From carry = (value >> (sizeof(From) * 8 - 1)) | 1;

        if constexpr (check_overflow) {
            DecimalV3Arithmetics<From, check_overflow>::div(value, scale_factor, &quotient);
            DecimalV3Arithmetics<From, check_overflow>::mod(value, scale_factor, &remainder);
            overflow = round_quotient<From, rule, true>(carry, quotient, scale_factor, remainder);
            *to_value = static_cast<To>(quotient);
            if constexpr (sizeof(From) > sizeof(To)) {
                static constexpr auto max_value = static_cast<From>(get_max<To>());
                static constexpr auto min_value = static_cast<From>(get_min<To>());
                return overflow || quotient > max_value || quotient < min_value;
            } else {
                return overflow;
            }
        } else {
            quotient = value / scale_factor;
            remainder = value % scale_factor;
            round_quotient<From, rule, false>(carry, quotient, scale_factor, remainder);
            *to_value = static_cast<To>(quotient);
            return false;
        }
    }

    template <typename From, typename To, bool check_overflow>
    static inline bool from_integer(From from_value, To const& scale_factor, To* dec_value) {
        return scale_up<From, To, check_overflow>(from_value, scale_factor, dec_value);
    }

    template <typename From, typename To, bool check_overflow>
    static inline bool to_integer(From const& dec_value, From const& scale_factor, To* to_value) {
        return scale_down<From, To, check_overflow>(dec_value, scale_factor, to_value);
    }

    template <typename From, typename To, typename S, bool is_scale_up, bool check_overflow>
    static inline bool to_decimal_truncate(From const& value, S const& scale_factor, To* to_value) {
        if constexpr (is_scale_up) {
            static_assert(std::is_same_v<S, To>, "S and U must be the same type");
            return scale_up<From, To, check_overflow>(value, scale_factor, to_value);
        } else {
            static_assert(std::is_same_v<From, S>, "T and S must be the same type");
            return scale_down<From, To, check_overflow>(value, scale_factor, to_value);
        }
    }

    template <typename From, typename To, typename S, bool is_scale_up, bool check_overflow>
    static inline bool to_decimal(From const& value, S const& scale_factor, To* to_value) {
        return round<From, To, S, ROUND_HALF_EVEN, is_scale_up, check_overflow>(value, scale_factor, to_value);
    }

    template <typename From, typename To, bool check_overflow>
    static inline bool to_decimal_trivial(From const& value, To* to_value) {
        *to_value = static_cast<To>(value);
        if constexpr (check_overflow) {
            if constexpr (sizeof(From) <= sizeof(To)) {
                return false;
            } else {
                static constexpr auto max_value = static_cast<From>(get_max<To>());
                static constexpr auto min_value = static_cast<From>(get_min<To>());
                return value > max_value || value < min_value;
            }
        } else {
            return false;
        }
    }

    template <typename From, typename To, typename S, DecimalRoundRule rule, bool is_scale_up, bool check_overflow>
    static inline bool round(From const& value, S const& scale_factor, To* to_value) {
        if constexpr (is_scale_up) {
            static_assert(std::is_same_v<S, To>, "S and U must be the same type");
            return scale_up<From, To, check_overflow>(value, scale_factor, to_value);
        } else {
            static_assert(std::is_same_v<From, S>, "T and S must be the same type");
            return scale_down_round<From, To, rule, check_overflow>(value, scale_factor, to_value);
        }
    }

    template <typename T, DecimalRoundRule rule, bool is_scale_up, bool check_overflow>
    static inline bool round(T const& value, T const& scale_factor, T* to_value) {
        return round<T, T, T, rule, is_scale_up, check_overflow>(value, scale_factor, to_value);
    }

private:
    static inline char* write_uint64(uint64_t value, char* p) {
        fmt::format_int digits(value);
        memcpy(p, digits.data(), digits.size());
        return p + digits.size();
    }

    // The integer part, then a decimal point and the fraction padded with zeros to `scale` digits.
    static inline char* write_uint64_decimal(uint64_t abs_value, int scale, char* p) {
        if (scale == 0) {
            return write_uint64(abs_value, p);
        }
        const auto scale_factor = static_cast<uint64_t>(get_scale_factor<int64_t>(scale));
        p = write_uint64(abs_value / scale_factor, p);
        *p++ = '.';
        fmt::format_int frac(abs_value % scale_factor);
        const size_t zeros = scale - frac.size();
        memset(p, '0', zeros);
        p += zeros;
        memcpy(p, frac.data(), frac.size());
        return p + frac.size();
    }

    // Same output as write_uint64_decimal(), for magnitudes or scales beyond 64 bits.
    template <typename ST>
    static inline char* write_decimal(typename unsigned_type<ST>::type abs_value, int scale, char* p) {
        using T = typename unsigned_type<ST>::type;
        const T scale_factor = get_scale_factor<ST>(scale);
        // divmod optimization
        T int_part = abs_value / scale_factor;
        T frac_part = abs_value % scale_factor;

        p = fmt::format_to(p, "{}", int_part);

        int low_scale = 0;
        int high_scale = scale;
        // bin search speedup computation for the number of dec-digits of the fraction part;
        while (low_scale < high_scale) {
            int mid_scale = (high_scale + low_scale) >> 1;
            T mid_scale_factor = get_scale_factor<ST>(mid_scale);
            if (mid_scale_factor <= frac_part) {
                low_scale = mid_scale + 1;
            } else {
                high_scale = mid_scale;
            }
        }
        // case 1: low_scale = scale, no zeros between decimal point and first non-zero dec-digit
        //         of fraction part.
        // case 2: low_scale < scale, (scale-low_scale) zeros are interpolated into str_decimal.
        if (scale) {
            *p++ = '.';
            const size_t zeros_interpolated = scale - low_scale;
            for (size_t i = 0; i < zeros_interpolated; ++i) {
                *p++ = '0';
            }
            if (frac_part) {
                p = fmt::format_to(p, "{}", frac_part);
            }
        }
        return p;
    }
};

} // namespace starrocks
