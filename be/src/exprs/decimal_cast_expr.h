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

#include <gutil/strings/fastmem.h>

#include "base/decimal_types.h"
#include "column/column_builder.h"
#include "exprs/function_helper.h"
#include "exprs/overflow.h"
#include "exprs/unary_function.h"
#include "types/decimalv3.h"
#include "types/variant.h"

namespace starrocks {

UNION_VALUE_GUARD(LogicalType, FixedNonDecimalTypeGuard, lt_is_fixed_non_decimal, lt_is_boolean_struct,
                  lt_is_integer_struct, lt_is_float_struct, lt_is_date_struct, lt_is_datetime_struct,
                  lt_is_decimalv2_struct, lt_is_time_struct)

template <OverflowMode overflow_mode, LogicalType Type, LogicalType ResultType>
struct DecimalDecimalCast {
    static inline ColumnPtr evaluate(const ColumnPtr& column, int to_precision, int to_scale,
                                     const uint8_t* input_nulls = nullptr) {
        return _evaluate(column, to_precision, to_scale, input_nulls, false);
    }

    // An explicit cast, which also gives NULL, or an error, for a value with more digits than to_precision
    static inline ColumnPtr evaluate_checking_precision(const ColumnPtr& column, int to_precision, int to_scale,
                                                        const uint8_t* input_nulls = nullptr) {
        return _evaluate(column, to_precision, to_scale, input_nulls, true);
    }

    static inline ColumnPtr _evaluate(const ColumnPtr& column, int to_precision, int to_scale,
                                      const uint8_t* input_nulls, bool check_precision) {
        using FromCppType = RunTimeCppType<Type>;
        using FromColumnType = RunTimeColumnType<Type>;
        using ToCppType = RunTimeCppType<ResultType>;
        using ToColumnType = RunTimeColumnType<ResultType>;
        auto num_rows = column->size();
        auto data_column = ColumnHelper::cast_to_raw<Type>(column);
        int from_scale = data_column->scale();

        // A value can have more digits than the target's precision where the target has fewer integer digits, or
        // as many and a lower scale, to which a value can round up
        const bool check_digits = check_precision && check_overflow<overflow_mode> &&
                                  to_precision - to_scale <= data_column->precision() - from_scale;

        // source type and target type has the same logical type and scale, and every value fits the target
        if (to_scale == from_scale && Type == ResultType &&
            (!check_digits || to_precision >= data_column->precision())) {
            auto result = column->clone();
            ColumnHelper::cast_to_raw<Type>(result.get())->set_precision(to_precision);
            return result;
        }

        const auto data = &data_column->get_data().front();

        typename ToColumnType::MutablePtr result = ToColumnType::create(to_precision, to_scale, num_rows);
        NullColumn::MutablePtr null_column;
        NullColumn::ValueType* nulls = nullptr;
        auto has_null = false;
        auto result_data = &ColumnHelper::cast_to_raw<ResultType>(result.get())->get_data().front();

        if constexpr (check_overflow<overflow_mode>) {
            null_column = NullColumn::create();
            null_column->resize(num_rows);
            nulls = &null_column->get_data().front();
        }

        if (to_scale == from_scale) {
            if constexpr (sizeof(FromCppType) <= sizeof(ToCppType)) {
                for (auto i = 0; i < num_rows; ++i) {
                    (void)DecimalV3Cast::to_decimal_trivial<FromCppType, ToCppType, check_overflow<overflow_mode>>(
                            data[i], &result_data[i]);
                    if constexpr (check_overflow<overflow_mode>) {
                        if (check_digits && DecimalV3Cast::exceeds_precision(result_data[i], to_precision)) {
                            if constexpr (error_if_overflow<overflow_mode>) {
                                if (!is_null_input_row(input_nulls, i)) {
                                    throw std::overflow_error("The type cast from decimal to decimal overflows");
                                }
                            } else {
                                static_assert(null_if_overflow<overflow_mode>);
                                has_null = true;
                                nulls[i] = DATUM_NULL;
                            }
                        }
                    }
                }
            } else {
                for (auto i = 0; i < num_rows; ++i) {
                    auto overflow =
                            DecimalV3Cast::to_decimal_trivial<FromCppType, ToCppType, check_overflow<overflow_mode>>(
                                    data[i], &result_data[i]);
                    if constexpr (check_overflow<overflow_mode>) {
                        overflow = overflow ||
                                   (check_digits && DecimalV3Cast::exceeds_precision(result_data[i], to_precision));
                        if (overflow) {
                            if constexpr (error_if_overflow<overflow_mode>) {
                                if (!is_null_input_row(input_nulls, i)) {
                                    throw std::overflow_error("The type cast from decimal to decimal overflows");
                                }
                            } else {
                                static_assert(null_if_overflow<overflow_mode>);
                                has_null = true;
                                nulls[i] = DATUM_NULL;
                            }
                        }
                    }
                }
            }
        } else if (to_scale > from_scale) {
            const auto scale_factor = get_scale_factor<ToCppType>(to_scale - from_scale);
            for (auto i = 0; i < num_rows; ++i) {
                auto overflow = DecimalV3Cast::to_decimal<FromCppType, ToCppType, ToCppType, true,
                                                          check_overflow<overflow_mode>>(data[i], scale_factor,
                                                                                         &result_data[i]);
                if constexpr (check_overflow<overflow_mode>) {
                    overflow = overflow ||
                               (check_digits && DecimalV3Cast::exceeds_precision(result_data[i], to_precision));
                    if (overflow) {
                        if constexpr (error_if_overflow<overflow_mode>) {
                            if (!is_null_input_row(input_nulls, i)) {
                                throw std::overflow_error("The type cast from decimal to decimal overflows");
                            }
                        } else {
                            static_assert(null_if_overflow<overflow_mode>);
                            has_null = true;
                            nulls[i] = DATUM_NULL;
                        }
                    }
                }
            }
        } else {
            const auto scale_factor = get_scale_factor<FromCppType>(from_scale - to_scale);
            for (auto i = 0; i < num_rows; ++i) {
                auto overflow = DecimalV3Cast::to_decimal<FromCppType, ToCppType, FromCppType, false,
                                                          check_overflow<overflow_mode>>(data[i], scale_factor,
                                                                                         &result_data[i]);
                if constexpr (check_overflow<overflow_mode>) {
                    overflow = overflow ||
                               (check_digits && DecimalV3Cast::exceeds_precision(result_data[i], to_precision));
                    if (overflow) {
                        if constexpr (error_if_overflow<overflow_mode>) {
                            if (!is_null_input_row(input_nulls, i)) {
                                throw std::overflow_error("The type cast from decimal to decimal overflows");
                            }
                        } else {
                            static_assert(null_if_overflow<overflow_mode>);
                            has_null = true;
                            nulls[i] = DATUM_NULL;
                        }
                    }
                }
            }
        }
        if constexpr (check_overflow<overflow_mode>) {
            ColumnBuilder<ResultType> builder(std::move(result), std::move(null_column), has_null);
            return builder.build(column->is_constant());
        } else {
            return result;
        }
    }
};
template <OverflowMode overflow_mode, LogicalType, LogicalType, typename = guard::Guard, typename = guard::Guard>
struct DecimalNonDecimalCast {};

// cast: bool,integer,float,datetime,date, time <-> decimal
template <OverflowMode overflow_mode, LogicalType DecimalType, LogicalType NonDecimalType>
struct DecimalNonDecimalCast<overflow_mode, DecimalType, NonDecimalType, DecimalLTGuard<DecimalType>,
                             FixedNonDecimalTypeGuard<NonDecimalType>> {
    using DecimalCppType = RunTimeCppType<DecimalType>;
    using DecimalColumnType = RunTimeColumnType<DecimalType>;
    using NonDecimalCppType = RunTimeCppType<NonDecimalType>;
    using NonDecimalColumnType = RunTimeColumnType<NonDecimalType>;

    static inline ColumnPtr decimal_from(const ColumnPtr& column, int precision, int scale,
                                         const uint8_t* input_nulls = nullptr) {
        return _decimal_from_any_scale(column, precision, scale, input_nulls, false);
    }

    // An explicit cast, which also gives NULL, or an error, for a value with more digits than the precision
    static inline ColumnPtr decimal_from_checking_precision(const ColumnPtr& column, int precision, int scale,
                                                            const uint8_t* input_nulls = nullptr) {
        return _decimal_from_any_scale(column, precision, scale, input_nulls, true);
    }

    static inline ColumnPtr _decimal_from_any_scale(const ColumnPtr& column, int precision, int scale,
                                                    const uint8_t* input_nulls, bool check_precision) {
        if (scale == 0) {
            return _decimal_from<true>(column, precision, scale, input_nulls, check_precision);
        } else {
            return _decimal_from<false>(column, precision, scale, input_nulls, check_precision);
        }
    }

    template <bool ZeroScale>
    static inline ColumnPtr _decimal_from(const ColumnPtr& column, int precision, int scale, const uint8_t* input_nulls,
                                          bool check_precision) {
        const auto num_rows = column->size();
        typename DecimalColumnType::MutablePtr result = DecimalColumnType::create(precision, scale, num_rows);
        const auto data = &ColumnHelper::cast_to_raw<NonDecimalType>(column.get())->immutable_data().front();
        auto result_data = &ColumnHelper::cast_to_raw<DecimalType>(result.get())->get_data().front();
        NullColumn::MutablePtr null_column;
        NullColumn::ValueType* nulls = nullptr;
        bool has_null = false;
        if constexpr (check_overflow<overflow_mode>) {
            null_column = NullColumn::create();
            null_column->resize(num_rows);
            nulls = &null_column->get_data().front();
        }

        [[maybe_unused]] const auto scale_factor = get_scale_factor<DecimalCppType>(scale);

#ifdef __AVX2__
        constexpr bool from_float_in_batch = lt_is_float<NonDecimalType> && !lt_is_decimal256<DecimalType>;
        [[maybe_unused]] double batch_limit = 0;
        if constexpr (from_float_in_batch) {
            batch_limit = DecimalV3Cast::from_float_batch_limit<DecimalCppType>(
                    precision, check_precision && check_overflow<overflow_mode>);
        }
#endif

        for (auto i = 0; i < num_rows; ++i) {
#ifdef __AVX2__
            if constexpr (from_float_in_batch) {
                constexpr int batch_size = DecimalV3Cast::kFromFloatBatchSize;
                if (i % batch_size == 0 && i + batch_size <= num_rows &&
                    DecimalV3Cast::from_float_batch(&data[i], static_cast<double>(scale_factor), batch_limit,
                                                    &result_data[i])) {
                    i += batch_size - 1;
                    continue;
                }
            }
#endif
            bool overflow = false;
            if constexpr (lt_is_boolean<NonDecimalType>) {
                using SignedBooleanType = std::make_signed_t<NonDecimalCppType>;
                overflow =
                        DecimalV3Cast::from_integer<SignedBooleanType, DecimalCppType, check_overflow<overflow_mode>>(
                                (SignedBooleanType)(data[i]), scale_factor, &result_data[i]);
            } else if constexpr (lt_is_integer<NonDecimalType>) {
                if constexpr (ZeroScale) {
                    // Fast path for integer-to-decimal conversion with scale 0.
                    overflow =
                            DecimalV3Cast::to_decimal_trivial<NonDecimalCppType, DecimalCppType,
                                                              check_overflow<overflow_mode>>(data[i], &result_data[i]);
                } else {
                    overflow = DecimalV3Cast::from_integer<NonDecimalCppType, DecimalCppType,
                                                           check_overflow<overflow_mode>>(data[i], scale_factor,
                                                                                          &result_data[i]);
                }
            } else if constexpr (lt_is_float<NonDecimalType>) {
                overflow = DecimalV3Cast::from_float<NonDecimalCppType, DecimalCppType>(data[i], scale_factor,
                                                                                        &result_data[i]);
            } else if constexpr (lt_is_time<NonDecimalType>) {
                double datum = timestamp::time_to_literal(data[i]);
                overflow = DecimalV3Cast::from_float<NonDecimalCppType, DecimalCppType>(datum, scale_factor,
                                                                                        &result_data[i]);
            } else if constexpr (lt_is_date<NonDecimalType>) {
                static_assert(std::is_same_v<NonDecimalCppType, DateValue>, "DateValue type is required");
                int32_t datum = ((DateValue&)data[i]).to_date_literal();
                overflow = DecimalV3Cast::from_integer<int32_t, DecimalCppType, check_overflow<overflow_mode>>(
                        datum, scale_factor, &result_data[i]);
            } else if constexpr (lt_is_datetime<NonDecimalType>) {
                static_assert(std::is_same_v<NonDecimalCppType, TimestampValue>, "TimestampValue type is required");
                auto datum = (int64_t)(((TimestampValue&)data[i]).to_timestamp_literal());
                overflow = DecimalV3Cast::from_integer<int64_t, DecimalCppType, check_overflow<overflow_mode>>(
                        datum, scale_factor, &result_data[i]);
            } else if constexpr (lt_is_decimalv2<NonDecimalType>) {
                static_assert(std::is_same_v<NonDecimalCppType, DecimalV2Value>, "TimestampValue type is required");
                auto datum = (int128_t)(((DecimalV2Value&)data[i]).value());
                if (scale == DecimalV2Value::SCALE) {
                    overflow =
                            DecimalV3Cast::to_decimal_trivial<int128_t, DecimalCppType, check_overflow<overflow_mode>>(
                                    datum, &result_data[i]);
                } else if (scale < DecimalV2Value::SCALE) {
                    const auto scale_up_factor = get_scale_factor<int128_t>(DecimalV2Value::SCALE - scale);
                    overflow = DecimalV3Cast::to_decimal<int128_t, DecimalCppType, int128_t, false,
                                                         check_overflow<overflow_mode>>(datum, scale_up_factor,
                                                                                        &result_data[i]);
                } else {
                    const auto scale_down_factor = get_scale_factor<DecimalCppType>(scale - DecimalV2Value::SCALE);
                    overflow = DecimalV3Cast::to_decimal<int128_t, DecimalCppType, DecimalCppType, true,
                                                         check_overflow<overflow_mode>>(datum, scale_down_factor,
                                                                                        &result_data[i]);
                }
            } else {
                static_assert(lt_is_fixed_non_decimal<NonDecimalType>,
                              "Only number type is a legal argument type to template parameter");
            }

            if constexpr (check_overflow<overflow_mode>) {
                overflow = overflow || (check_precision && DecimalV3Cast::exceeds_precision(result_data[i], precision));
                if (overflow) {
                    if constexpr (error_if_overflow<overflow_mode>) {
                        if (!is_null_input_row(input_nulls, i)) {
                            throw std::overflow_error("The type cast from other types to decimal overflows");
                        }
                    } else {
                        static_assert(null_if_overflow<overflow_mode>);
                        has_null = true;
                        nulls[i] = DATUM_NULL;
                    }
                }
            }
        }

        if constexpr (check_overflow<overflow_mode>) {
            ColumnBuilder<DecimalType> builder(std::move(result), std::move(null_column), has_null);
            return builder.build(column->is_constant());
        } else {
            return result;
        }
    }

    static inline ColumnPtr decimal_to(const ColumnPtr& column, const uint8_t* input_nulls = nullptr) {
        const auto num_rows = column->size();
        typename NonDecimalColumnType::MutablePtr result = NonDecimalColumnType::create();
        result->resize(num_rows);
        const auto data_column = ColumnHelper::cast_to_raw<DecimalType>(column);
        int scale = data_column->scale();
        const auto data = &data_column->get_data().front();
        auto result_data = &ColumnHelper::cast_to_raw<NonDecimalType>(result.get())->get_data().front();

        NullColumn::MutablePtr null_column;
        NullColumn::ValueType* nulls = nullptr;
        bool has_null = false;
        if constexpr (check_overflow<overflow_mode>) {
            null_column = NullColumn::create();
            null_column->resize(num_rows);
            nulls = &null_column->get_data().front();
        }

        [[maybe_unused]] const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        for (int i = 0; i < num_rows; ++i) {
            bool overflow = false;
            if constexpr (lt_is_boolean<NonDecimalType>) {
                static constexpr auto zero = DecimalCppType(0);
                result_data[i] = (data[i] != zero);
            } else if constexpr (lt_is_integer<NonDecimalType>) {
                overflow = DecimalV3Cast::to_integer<DecimalCppType, NonDecimalCppType, check_overflow<overflow_mode>>(
                        data[i], scale_factor, &result_data[i]);
            } else if constexpr (lt_is_float<NonDecimalType>) {
                DecimalV3Cast::to_float<DecimalCppType, NonDecimalCppType>(data[i], scale_factor, &result_data[i]);
            } else if constexpr (lt_is_time<NonDecimalType>) {
                double datumf;
                DecimalV3Cast::to_float<DecimalCppType, NonDecimalCppType>(data[i], scale_factor, &datumf);
                uint64_t datum = datumf;
                uint64_t hour = datum / 10000;
                uint64_t min = (datum / 100) % 100;
                uint64_t sec = datum % 100;
                result_data[i] = (hour * 60 + min) * 60 + sec;
                if constexpr (check_overflow<overflow_mode>) {
                    overflow = overflow || (min > 59 || sec > 59);
                }
            } else if constexpr (lt_is_date<NonDecimalType>) {
                static_assert(std::is_same_v<NonDecimalCppType, DateValue>, "DateValue type is required");
                int64_t datum;
                overflow = DecimalV3Cast::to_integer<DecimalCppType, int64_t, check_overflow<overflow_mode>>(
                        data[i], scale_factor, &datum);
                auto& date_value = (DateValue&)result_data[i];
                if constexpr (check_overflow<overflow_mode>) {
                    overflow = overflow || !date_value.from_date_literal_with_check(datum);
                } else {
                    date_value.from_date_literal(datum);
                }
            } else if constexpr (lt_is_datetime<NonDecimalType>) {
                static_assert(std::is_same_v<NonDecimalCppType, TimestampValue>, "TimestampValue is required");
                int64_t datum;
                overflow = DecimalV3Cast::to_integer<DecimalCppType, int64_t, check_overflow<overflow_mode>>(
                        data[i], scale_factor, &datum);
                auto& timestamp_value = (TimestampValue&)result_data[i];
                if constexpr (check_overflow<overflow_mode>) {
                    overflow = overflow || !timestamp_value.from_timestamp_literal_with_check((uint64_t)datum);
                } else {
                    timestamp_value.from_timestamp_literal((uint64_t)datum);
                }
            } else if constexpr (lt_is_decimalv2<NonDecimalType>) {
                static_assert(std::is_same_v<NonDecimalCppType, DecimalV2Value>, "TimestampValue type is required");
                int128_t datum;
                if (scale == DecimalV2Value::SCALE) {
                    overflow =
                            DecimalV3Cast::to_decimal_trivial<DecimalCppType, int128_t, check_overflow<overflow_mode>>(
                                    data[i], &datum);
                } else if (scale < DecimalV2Value::SCALE) {
                    const auto scale_up_factor = get_scale_factor<int128_t>(DecimalV2Value::SCALE - scale);
                    overflow =
                            DecimalV3Cast::to_decimal<DecimalCppType, int128_t, int128_t, true,
                                                      check_overflow<overflow_mode>>(data[i], scale_up_factor, &datum);
                } else {
                    const auto scale_down_factor = get_scale_factor<DecimalCppType>(scale - DecimalV2Value::SCALE);
                    overflow = DecimalV3Cast::to_decimal<DecimalCppType, int128_t, DecimalCppType, false,
                                                         check_overflow<overflow_mode>>(data[i], scale_down_factor,
                                                                                        &datum);
                }
                auto& decimalV2_value = (DecimalV2Value&)result_data[i];
                decimalV2_value.set_value(datum);
            } else {
                static_assert(lt_is_number<NonDecimalType>,
                              "Only number type is a legal argument type to template parameter");
            }

            if (check_overflow<overflow_mode>) {
                if (overflow) {
                    if constexpr (error_if_overflow<overflow_mode>) {
                        if (!is_null_input_row(input_nulls, i)) {
                            throw std::overflow_error("The type cast from decimal to other types overflows");
                        }
                    } else {
                        static_assert(null_if_overflow<overflow_mode>);
                        nulls[i] = DATUM_NULL;
                        has_null = true;
                    }
                }
            }
        }
        if constexpr (check_overflow<overflow_mode>) {
            ColumnBuilder<NonDecimalType> builder(std::move(result), std::move(null_column), has_null);
            return builder.build(false);
        } else {
            return result;
        }
    }
};

// cast: char/varchar <-> decimal
template <OverflowMode overflow_mode, LogicalType DecimalType, LogicalType StringType>
struct DecimalNonDecimalCast<overflow_mode, DecimalType, StringType, DecimalLTGuard<DecimalType>,
                             StringLTGuard<StringType>> {
    using DecimalCppType = RunTimeCppType<DecimalType>;
    using DecimalColumnType = RunTimeColumnType<DecimalType>;
    using StringCppType = RunTimeCppType<StringType>;
    using StringColumnType = RunTimeColumnType<StringType>;

    static inline ColumnPtr decimal_from(const ColumnPtr& column, int precision, int scale,
                                         const uint8_t* input_nulls = nullptr) {
        return _decimal_from(column, precision, scale, input_nulls, false);
    }

    // An explicit cast, which also gives NULL, or an error, for a value with more digits than the precision
    static inline ColumnPtr decimal_from_checking_precision(const ColumnPtr& column, int precision, int scale,
                                                            const uint8_t* input_nulls = nullptr) {
        return _decimal_from(column, precision, scale, input_nulls, true);
    }

    static inline ColumnPtr _decimal_from(const ColumnPtr& column, int precision, int scale, const uint8_t* input_nulls,
                                          bool check_precision) {
        const auto num_rows = column->size();
        typename DecimalColumnType::MutablePtr result = DecimalColumnType::create(precision, scale, num_rows);
        auto result_data = &ColumnHelper::cast_to_raw<DecimalType>(result.get())->get_data().front();
        NullColumn::MutablePtr null_column;
        NullColumn::ValueType* nulls = nullptr;
        auto has_null = false;
        if constexpr (check_overflow<overflow_mode>) {
            null_column = NullColumn::create();
            null_column->resize(num_rows);
            nulls = &null_column->get_data().front();
        }
        const auto binary_data = ColumnHelper::cast_to_raw<StringType>(column);
        for (auto i = 0; i < num_rows; ++i) {
            auto slice = binary_data->get_slice(i);
            auto overflow = DecimalV3Cast::from_string<DecimalCppType>(
                    &result_data[i], decimal_precision_limit<DecimalCppType>, scale, slice.data, slice.size);
            if constexpr (check_overflow<overflow_mode>) {
                overflow = overflow || (check_precision && DecimalV3Cast::exceeds_precision(result_data[i], precision));
                if (overflow) {
                    if constexpr (error_if_overflow<overflow_mode>) {
                        if (!is_null_input_row(input_nulls, i)) {
                            throw std::overflow_error("The type cast from string to decimal overflows");
                        }
                    } else {
                        static_assert(null_if_overflow<overflow_mode>);
                        has_null = true;
                        nulls[i] = DATUM_NULL;
                    }
                }
            }
        }
        if constexpr (check_overflow<overflow_mode>) {
            ColumnBuilder<DecimalType> builder(std::move(result), std::move(null_column), has_null);
            return builder.build(column->is_constant());
        } else {
            return result;
        }
    }

    static inline ColumnPtr decimal_to(const ColumnPtr& column, const uint8_t* /*input_nulls*/ = nullptr) {
        const auto num_rows = column->size();
        auto result = BinaryColumn::create();
        auto& bytes = result->get_bytes();
        auto& offsets = result->get_offset();
        size_t max_length = decimal_precision_limit<DecimalCppType> + 4;
        offsets.make_room(num_rows + 1, num_rows * max_length);
        offsets.set(0, 0);
        bytes.resize(num_rows * max_length);
        auto bytes_data = &bytes.front();
        auto data_column = ColumnHelper::cast_to_raw<DecimalType>(column);
        auto data = &data_column->get_data().front();
        int precision = data_column->precision();
        int scale = data_column->scale();
        size_t bytes_off = 0;
        for (auto i = 0; i < num_rows; ++i) {
            auto s = DecimalV3Cast::to_string<DecimalCppType>(data[i], precision, scale);
            strings::memcpy_inlined(bytes_data + bytes_off, s.data(), s.size());
            bytes_off += s.size();
            offsets.set(i + 1, bytes_off);
        }
        bytes.resize(bytes_off);
        return result;
    }
};

// cast: variant <-> decimal
template <typename SrcType, typename DstType>
inline static bool convert_variant_decimal(SrcType src_value, int src_scale, DstType* dst_value, int dst_scale) {
    constexpr bool check_overflow = true;

    if (dst_scale == src_scale) {
        return DecimalV3Cast::to_decimal_trivial<SrcType, DstType, check_overflow>(src_value, dst_value);
    } else if (dst_scale > src_scale) {
        const auto scale_factor = get_scale_factor<DstType>(dst_scale - src_scale);
        return DecimalV3Cast::to_decimal<SrcType, DstType, DstType, true, check_overflow>(src_value, scale_factor,
                                                                                          dst_value);
    } else {
        const auto scale_factor = get_scale_factor<SrcType>(src_scale - dst_scale);
        return DecimalV3Cast::to_decimal<SrcType, DstType, SrcType, false, check_overflow>(src_value, scale_factor,
                                                                                           dst_value);
    }
}

// check_precision: an explicit cast also overflows for a value with more digits than the precision
template <typename DecimalCppType>
inline static StatusOr<bool> cast_variant_to_decimal(DecimalCppType* dst_value, const VariantValue& variant,
                                                     int precision, int scale, bool check_precision = false) {
    if (scale < 0 || precision <= 0 || scale > precision || scale > decimal_precision_limit<DecimalCppType> ||
        precision > decimal_precision_limit<DecimalCppType>) {
        return Status::InvalidArgument(
                fmt::format("Invalid decimal target precision/scale: precision={}, scale={}, limit={}", precision,
                            scale, decimal_precision_limit<DecimalCppType>));
    }
    const VariantType type = variant.type();
    bool overflow = false;

    switch (type) {
    case VariantType::DECIMAL4: {
        ASSIGN_OR_RETURN(auto src_decimal, variant.get_decimal4());
        if (src_decimal.scale < 0 || src_decimal.scale > decimal_precision_limit<int32_t>) {
            return Status::InvalidArgument(fmt::format("Invalid variant decimal4 scale: {}", src_decimal.scale));
        }
        overflow = convert_variant_decimal<int32_t, DecimalCppType>(src_decimal.value, src_decimal.scale, dst_value,
                                                                    scale);
        break;
    }
    case VariantType::DECIMAL8: {
        ASSIGN_OR_RETURN(auto src_decimal, variant.get_decimal8());
        if (src_decimal.scale < 0 || src_decimal.scale > decimal_precision_limit<int64_t>) {
            return Status::InvalidArgument(fmt::format("Invalid variant decimal8 scale: {}", src_decimal.scale));
        }
        overflow = convert_variant_decimal<int64_t, DecimalCppType>(src_decimal.value, src_decimal.scale, dst_value,
                                                                    scale);
        break;
    }
    case VariantType::DECIMAL16: {
        ASSIGN_OR_RETURN(auto src_decimal, variant.get_decimal16());
        if (src_decimal.scale < 0 || src_decimal.scale > decimal_precision_limit<int128_t>) {
            return Status::InvalidArgument(fmt::format("Invalid variant decimal16 scale: {}", src_decimal.scale));
        }
        overflow = convert_variant_decimal<int128_t, DecimalCppType>(src_decimal.value, src_decimal.scale, dst_value,
                                                                     scale);
        break;
    }
    case VariantType::INT8: {
        auto value = variant.get_int8();
        if (!value.ok()) return value.status();
        const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        overflow = DecimalV3Cast::from_integer<int8_t, DecimalCppType, true>(value.value(), scale_factor, dst_value);
        break;
    }
    case VariantType::INT16: {
        auto value = variant.get_int16();
        if (!value.ok()) return value.status();
        const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        overflow = DecimalV3Cast::from_integer<int16_t, DecimalCppType, true>(value.value(), scale_factor, dst_value);
        break;
    }
    case VariantType::INT32: {
        auto value = variant.get_int32();
        if (!value.ok()) return value.status();
        const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        overflow = DecimalV3Cast::from_integer<int32_t, DecimalCppType, true>(value.value(), scale_factor, dst_value);
        break;
    }
    case VariantType::INT64: {
        auto value = variant.get_int64();
        if (!value.ok()) return value.status();
        const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        overflow = DecimalV3Cast::from_integer<int64_t, DecimalCppType, true>(value.value(), scale_factor, dst_value);
        break;
    }
    case VariantType::FLOAT: {
        auto value = variant.get_float();
        if (!value.ok()) return value.status();
        const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        overflow = DecimalV3Cast::from_float<float, DecimalCppType>(value.value(), scale_factor, dst_value);
        break;
    }
    case VariantType::DOUBLE: {
        auto value = variant.get_double();
        if (!value.ok()) return value.status();
        const auto scale_factor = get_scale_factor<DecimalCppType>(scale);
        overflow = DecimalV3Cast::from_float<double, DecimalCppType>(value.value(), scale_factor, dst_value);
        break;
    }
    case VariantType::STRING: {
        ASSIGN_OR_RETURN(auto str, variant.get_string());
        overflow = DecimalV3Cast::from_string<DecimalCppType>(dst_value, precision, scale, str.data(), str.size());
        break;
    }

    default:
        LogicalType decimal_type;
        if constexpr (std::is_same_v<DecimalCppType, int32_t>) {
            decimal_type = TYPE_DECIMAL32;
        } else if constexpr (std::is_same_v<DecimalCppType, int64_t>) {
            decimal_type = TYPE_DECIMAL64;
        } else if constexpr (std::is_same_v<DecimalCppType, int128_t>) {
            decimal_type = TYPE_DECIMAL128;
        } else {
            decimal_type = TYPE_UNKNOWN;
        }
        return Status::NotSupported(fmt::format("The type cast from variant(type={}) to {} is not supported",
                                                VariantUtil::variant_type_to_string(type),
                                                logical_type_to_string(decimal_type)));
    }

    return overflow || (check_precision && DecimalV3Cast::exceeds_precision(*dst_value, precision));
}
template <OverflowMode overflow_mode, LogicalType DecimalType, LogicalType VariantType>
struct DecimalNonDecimalCast<overflow_mode, DecimalType, VariantType, DecimalLTGuard<DecimalType>,
                             VariantGuard<VariantType>> {
    using DecimalCppType = RunTimeCppType<DecimalType>;
    using DecimalColumnType = RunTimeColumnType<DecimalType>;

    static inline ColumnPtr decimal_from(const ColumnPtr& column, int precision, int scale,
                                         const uint8_t* input_nulls = nullptr) {
        return _decimal_from(column, precision, scale, input_nulls, false);
    }

    // An explicit cast, which also gives NULL, or an error, for a value with more digits than the precision
    static inline ColumnPtr decimal_from_checking_precision(const ColumnPtr& column, int precision, int scale,
                                                            const uint8_t* input_nulls = nullptr) {
        return _decimal_from(column, precision, scale, input_nulls, true);
    }

    static inline ColumnPtr _decimal_from(const ColumnPtr& column, int precision, int scale, const uint8_t* input_nulls,
                                          bool check_precision) {
        const auto num_rows = column->size();
        typename DecimalColumnType::MutablePtr result = DecimalColumnType::create(precision, scale, num_rows);
        auto result_data = &ColumnHelper::cast_to_raw<DecimalType>(result.get())->get_data().front();
        NullColumn::MutablePtr null_column;
        NullColumn::ValueType* nulls = nullptr;
        auto has_null = false;
        if constexpr (check_overflow<overflow_mode>) {
            null_column = NullColumn::create();
            null_column->resize(num_rows);
            nulls = &null_column->get_data().front();
        }

        const auto variant_column = ColumnHelper::cast_to_raw<VariantType>(column);
        for (auto i = 0; i < num_rows; ++i) {
            // The value under a NULL row is not looked at: it may not convert, or not fit the precision
            if (is_null_input_row(input_nulls, i)) {
                if constexpr (check_overflow<overflow_mode>) {
                    has_null = true;
                    nulls[i] = DATUM_NULL;
                }
                continue;
            }
            const size_t variant_row = column->is_constant() ? 0 : i;
            VariantRowRef row_ref;
            VariantRowValue variant_buffer;
            if (!variant_column->try_get_row_ref(variant_row, &row_ref)) {
                const VariantRowValue* variant = variant_column->get_row_value(variant_row, &variant_buffer);
                if (variant == nullptr) {
                    if constexpr (check_overflow<overflow_mode>) {
                        has_null = true;
                        nulls[i] = DATUM_NULL;
                        continue;
                    }
                    throw std::runtime_error("Failed to materialize variant row during cast to decimal");
                }
                row_ref = variant->as_ref();
            }
            const VariantValue& value = row_ref.get_value();

            if constexpr (check_overflow<overflow_mode>) {
                if (value.type() == VariantType::NULL_TYPE) {
                    has_null = true;
                    nulls[i] = DATUM_NULL;
                    continue;
                }
            }

            auto overflow =
                    cast_variant_to_decimal<DecimalCppType>(&result_data[i], value, precision, scale, check_precision);
            if (!overflow.ok()) {
                throw std::runtime_error(overflow.status().to_string());
            }

            if constexpr (check_overflow<overflow_mode>) {
                if (overflow.ok() && overflow.value()) {
                    if constexpr (error_if_overflow<overflow_mode>) {
                        throw std::overflow_error("The type cast from variant to decimal overflows");
                    } else {
                        static_assert(null_if_overflow<overflow_mode>);
                        has_null = true;
                        nulls[i] = DATUM_NULL;
                    }
                }
            }
        }

        if constexpr (check_overflow<overflow_mode>) {
            ColumnBuilder<DecimalType> builder(std::move(result), std::move(null_column), has_null);
            return builder.build(column->is_constant());
        } else {
            return result;
        }
    }
};

template <OverflowMode overflow_mode>
struct DecimalToDecimal {
    template <LogicalType Type, LogicalType ResultType, typename... Args>
    static inline ColumnPtr evaluate(const ColumnPtr& column, Args&&... args) {
        return DecimalDecimalCast<overflow_mode, Type, ResultType>::evaluate(column, std::forward<Args>(args)...);
    }
};

// cast: convert to decimal type from other types
template <OverflowMode overflow_mode>
struct DecimalFrom {
    template <LogicalType Type, LogicalType ResultType, typename... Args>
    static inline ColumnPtr evaluate(const ColumnPtr& column, Args&&... args) {
        return DecimalNonDecimalCast<overflow_mode, ResultType, Type>::decimal_from(column,
                                                                                    std::forward<Args>(args)...);
    }
};

// An explicit cast to a DECIMAL, which also gives NULL, or an error, for a value with more digits than the precision
template <OverflowMode overflow_mode>
struct DecimalToDecimalCheckingPrecision {
    template <LogicalType Type, LogicalType ResultType, typename... Args>
    static inline ColumnPtr evaluate(const ColumnPtr& column, Args&&... args) {
        return DecimalDecimalCast<overflow_mode, Type, ResultType>::evaluate_checking_precision(
                column, std::forward<Args>(args)...);
    }
};

template <OverflowMode overflow_mode>
struct DecimalFromCheckingPrecision {
    template <LogicalType Type, LogicalType ResultType, typename... Args>
    static inline ColumnPtr evaluate(const ColumnPtr& column, Args&&... args) {
        return DecimalNonDecimalCast<overflow_mode, ResultType, Type>::decimal_from_checking_precision(
                column, std::forward<Args>(args)...);
    }
};

// cast: convert to other types from decimal type
template <OverflowMode overflow_mode>
struct DecimalTo {
    template <LogicalType Type, LogicalType ResultType, typename... Args>
    static inline ColumnPtr evaluate(const ColumnPtr& column, Args&&... args) {
        return DecimalNonDecimalCast<overflow_mode, Type, ResultType>::decimal_to(column, std::forward<Args>(args)...);
    }
};

// Drives a decimal cast op (DecimalFrom, DecimalTo, DecimalToDecimal) under REPORT_ERROR.
// VectorizedUnaryFunction hands the op only the data column of a nullable input, so the op would also check the
// undefined data slot of a null row and raise a spurious overflow error. Pass the input's null flags down instead,
// so the op reports an overflow only for a non-null row.
template <typename CastOp>
class NullAwareReportErrorDecimalCastFunction {
public:
    template <LogicalType Type, LogicalType ResultType, typename... Args>
    static ColumnPtr evaluate(const ColumnPtr& column, const Args&... args) {
        if (column->is_constant() || !column->has_null()) {
            return VectorizedUnaryFunction<CastOp>::template evaluate<Type, ResultType>(column, args...);
        }
        const auto* nullable = down_cast<const NullableColumn*>(column.get());
        // Copy the null flags as DealNullableColumnUnaryFunction does: NullableColumn::create takes the null column
        // without copy-on-write, so sharing it would let a later in-place write to the result's nulls reach the input.
        NullColumnPtr null_column = NullColumn::static_pointer_cast(nullable->null_column()->clone());
        ColumnPtr result = CastOp::template evaluate<Type, ResultType>(nullable->data_column(), args...,
                                                                       null_column->immutable_data().data());
        return FunctionHelper::merge_column_and_null_column(std::move(result), std::move(null_column));
    }
};

template <template <OverflowMode> class CastOp, OverflowMode overflow_mode>
using VectorizedDecimalCastFunction = std::conditional_t<error_if_overflow<overflow_mode>,
                                                         NullAwareReportErrorDecimalCastFunction<CastOp<overflow_mode>>,
                                                         VectorizedUnaryFunction<CastOp<overflow_mode>>>;

} // namespace starrocks
