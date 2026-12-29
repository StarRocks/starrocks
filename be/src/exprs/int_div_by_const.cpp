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

#include "exprs/int_div_by_const.h"

#include <libdivide.h>

#include <type_traits>

#include "column/column_helper.h"
#include "column/nullable_column.h"

namespace starrocks {

template <LogicalType Type, bool IsMod>
ColumnPtr int_div_mod_by_const_impl(const ColumnPtr& lhs, const ColumnPtr& rhs) {
    if (!rhs->is_constant() || rhs->only_null() || lhs->is_constant() || lhs->only_null()) {
        return nullptr;
    }
    using CppType = RunTimeCppType<Type>;
    using DivType = std::conditional_t<sizeof(CppType) <= sizeof(int32_t), int32_t, int64_t>;
    using UDivType = std::make_unsigned_t<DivType>;

    const CppType divisor =
            ColumnHelper::cast_to_raw<Type>(ColumnHelper::get_data_column(rhs.get()))->immutable_data()[0];
    // 0 turns every row into NULL, and -1 has the MIN / -1 overflow rule: both stay on the generic path.
    if (divisor == 0 || divisor == -1) {
        return nullptr;
    }
    const libdivide::divider<DivType> fast_divisor(divisor);

    const size_t size = lhs->size();
    const CppType* dividend =
            ColumnHelper::cast_to_raw<Type>(ColumnHelper::get_data_column(lhs.get()))->immutable_data().data();
    auto result = RunTimeColumnType<Type>::create();
    result->resize_uninitialized(size);
    CppType* out = result->get_data().data();
    for (size_t i = 0; i < size; ++i) {
        const DivType quotient = static_cast<DivType>(dividend[i]) / fast_divisor;
        if constexpr (IsMod) {
            out[i] = static_cast<CppType>(static_cast<UDivType>(dividend[i]) -
                                          static_cast<UDivType>(quotient) * static_cast<UDivType>(divisor));
        } else {
            out[i] = static_cast<CppType>(quotient);
        }
    }

    NullColumn::MutablePtr nulls;
    if (lhs->has_null()) {
        nulls = NullColumn::static_pointer_cast(down_cast<const NullableColumn*>(lhs.get())->null_column()->clone());
    } else {
        nulls = NullColumn::create(size, 0);
    }
    return NullableColumn::create(std::move(result), std::move(nulls));
}

template ColumnPtr int_div_mod_by_const_impl<TYPE_TINYINT, false>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_TINYINT, true>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_SMALLINT, false>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_SMALLINT, true>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_INT, false>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_INT, true>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_BIGINT, false>(const ColumnPtr&, const ColumnPtr&);
template ColumnPtr int_div_mod_by_const_impl<TYPE_BIGINT, true>(const ColumnPtr&, const ColumnPtr&);

} // namespace starrocks
