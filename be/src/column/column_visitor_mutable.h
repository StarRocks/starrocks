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

#include "base/types/decimal12.h"
#include "base/types/int96.h"
#include "base/types/uint24.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "types/decimalv2_value.h"

namespace starrocks {
class GeoColumn;
class ColumnVisitorMutable {
public:
    virtual ~ColumnVisitorMutable() = default;

    // The default implementation of `visit` will return `Status::NotSupported`
    virtual Status visit(AdaptiveNullableColumn* column);
    virtual Status visit(NullableColumn* column);
    virtual Status visit(ConstColumn* column);
    virtual Status visit(ArrayColumn* column);
    virtual Status visit(MapColumn* column);
    virtual Status visit(StructColumn* column);
    virtual Status visit(BinaryColumn* column);
    virtual Status visit(Int8Column* column);
    virtual Status visit(UInt8Column* column);
    virtual Status visit(Int16Column* column);
    virtual Status visit(UInt16Column* column);
    virtual Status visit(Int32Column* column);
    virtual Status visit(UInt32Column* column);
    virtual Status visit(Int64Column* column);
    virtual Status visit(UInt64Column* column);
    virtual Status visit(Int128Column* column);
    virtual Status visit(DoubleColumn* column);
    virtual Status visit(FloatColumn* column);
    virtual Status visit(DateColumn* column);
    virtual Status visit(TimestampColumn* column);
    virtual Status visit(TimestampTzColumn* column);
    virtual Status visit(DecimalColumn* column);
    virtual Status visit(Decimal32Column* column);
    virtual Status visit(Decimal64Column* column);
    virtual Status visit(Decimal128Column* column);
    virtual Status visit(Decimal256Column* column);
    virtual Status visit(HyperLogLogColumn* column);
    virtual Status visit(BitmapColumn* column);
    virtual Status visit(PercentileColumn* column);
    virtual Status visit(JsonColumn* column);
    virtual Status visit(VariantColumn* column);
    virtual Status visit(FileColumn* column);
    virtual Status visit(FixedLengthColumn<int96_t>* column);
    virtual Status visit(FixedLengthColumn<uint24_t>* column);
    virtual Status visit(FixedLengthColumn<decimal12_t>* column);

    // NOTE: Inherited classes normally don't need to implement the following methods, they are
    // defined here mainly for successful compiling.
    virtual Status visit(FixedLengthColumnBase<int8_t>* column);
    virtual Status visit(FixedLengthColumnBase<uint8_t>* column);
    virtual Status visit(FixedLengthColumnBase<int16_t>* column);
    virtual Status visit(FixedLengthColumnBase<uint16_t>* column);
    virtual Status visit(FixedLengthColumnBase<int32_t>* column);
    virtual Status visit(FixedLengthColumnBase<uint32_t>* column);
    virtual Status visit(FixedLengthColumnBase<int64_t>* column);
    virtual Status visit(FixedLengthColumnBase<uint64_t>* column);
    virtual Status visit(FixedLengthColumnBase<int128_t>* column);
    virtual Status visit(FixedLengthColumnBase<int256_t>* column);
    virtual Status visit(FixedLengthColumnBase<float>* column);
    virtual Status visit(FixedLengthColumnBase<double>* column);
    virtual Status visit(FixedLengthColumnBase<DateValue>* column);
    virtual Status visit(FixedLengthColumnBase<DecimalV2Value>* column);
    virtual Status visit(FixedLengthColumnBase<TimestampValue>* column);
    virtual Status visit(FixedLengthColumnBase<TimestampTzValue>* column);
    virtual Status visit(FixedLengthColumnBase<int96_t>* column);
    virtual Status visit(FixedLengthColumnBase<uint24_t>* column);
    virtual Status visit(FixedLengthColumnBase<decimal12_t>* column);
    virtual Status visit(ObjectColumn<JsonValue>* column);
    virtual Status visit(ObjectColumn<VariantRowValue>* column);
    virtual Status visit(ArrayViewColumn* column) { return Status::NotSupported("ArrayViewColumn is not supported"); }
    virtual Status visit(ColumnView* column) { return Status::NotSupported("ColumnView is not supported"); }
    virtual Status visit(GeoColumn* column);
};
} // namespace starrocks
