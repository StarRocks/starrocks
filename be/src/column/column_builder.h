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

#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include "base/container/raw_container.h"
#include "column/column_helper.h"
#include "column/runtime_type_traits.h"

namespace starrocks {

template <LogicalType Type>
class ColumnBuilder {
public:
    using DataColumn = RunTimeColumnType<Type>;
    using DataColumnMutablePtr = typename RunTimeColumnType<Type>::MutablePtr;
    using NullColumnMutablePtr = NullColumn::MutablePtr;
    using DatumType = RunTimeCppType<Type>;
    using MovableType = RunTimeCppMovableType<Type>;

    ColumnBuilder(int32_t chunk_size) {
        static_assert(!lt_is_decimal<Type>, "Not support Decimal32/64/128 types");
        static_assert(!lt_is_geo<Type>, "GEO columns need a descriptor: use ColumnBuilder(chunk_size, descriptor)");
        _has_null = false;
        _column = RunTimeColumnType<Type>::create();
        _null_column = NullColumn::create();
        reserve(chunk_size);
    }

    ColumnBuilder(int32_t chunk_size, int precision, int scale) {
        static_assert(!lt_is_geo<Type>, "GEO columns need a descriptor: use ColumnBuilder(chunk_size, descriptor)");
        _has_null = false;
        _column = RunTimeColumnType<Type>::create();
        _null_column = NullColumn::create();
        reserve(chunk_size);

        if constexpr (lt_is_decimal<Type>) {
            static constexpr auto max_precision = decimal_precision_limit<DatumType>;
            DCHECK(0 <= scale && scale <= precision && precision <= max_precision);
            auto raw_column = ColumnHelper::cast_to_raw<Type>(_column.get());
            raw_column->set_precision(precision);
            raw_column->set_scale(scale);
        }
    }

    // A GeoColumn carries the column's GEO type (logical type, edges, CRS, SRID), which a default-constructed
    // one lacks, so GEO builders take it explicitly. Values are appended as WKB slices.
    ColumnBuilder(int32_t chunk_size, GeoColumnDescriptor descriptor) {
        static_assert(lt_is_geo<Type>, "Only GEO columns take a GeoColumnDescriptor");
        _has_null = false;
        _column = DataColumn::create(std::move(descriptor));
        _null_column = NullColumn::create();
        reserve(chunk_size);
    }

    ColumnBuilder(DataColumnMutablePtr&& column, NullColumnMutablePtr&& null_column, bool has_null)
            : _column(std::move(column)), _null_column(std::move(null_column)), _has_null(has_null) {}
    //do nothing ctor, members are initialized by its offsprings.
    explicit ColumnBuilder(void*) {}

    void append(const DatumType& value) {
        _null_column->append(DATUM_NOT_NULL);
        _column->append(value);
    }

    void append(MovableType value) {
        _null_column->append(DATUM_NOT_NULL);
        _column->append(std::move(value));
    }

    void append(const DatumType& value, bool is_null) {
        _has_null = _has_null | is_null;
        _null_column->append(is_null);
        _column->append(value);
    }

    void append(MovableType value, bool is_null) {
        _has_null = _has_null | is_null;
        _null_column->append(is_null);
        _column->append(std::move(value));
    }

    void append_null() {
        _has_null = true;
        _null_column->append(DATUM_NULL);
        _column->append_default();
    }

    void append_nulls(int count) {
        _has_null = true;
        for (int i = 0; i < count; i++) {
            _null_column->append(DATUM_NULL);
        }
        _column->append_default(count);
    }

    MutableColumnPtr build(bool is_const) {
        if (is_const && _has_null) {
            return ColumnHelper::create_const_null_column(_column->size());
        }

        if (is_const) {
            return ConstColumn::create(std::move(*_column).mutate(), _column->size());
        } else if (_has_null) {
            return NullableColumn::create(std::move(*_column).mutate(), std::move(*_null_column).mutate());
        } else {
            return std::move(*_column).mutate();
        }
    }

    MutableColumnPtr build_nullable_column() {
        return NullableColumn::create(std::move(*_column).mutate(), std::move(*_null_column).mutate());
    }

    // Same result as build_nullable_column(), without its copy: mutate() clones both columns while
    // enable_cow_optimization is off (the default), although the builder is their only owner. This hands them over
    // instead, and leaves the builder empty; do not use it afterwards.
    // Only the columns themselves are handed over: their subcolumns still go through mutate(), so a VARIANT column's
    // subcolumns are copied as before. A JSON column built here has none, since it only gets flat columns on reads.
    MutableColumnPtr release_nullable_column() && {
        return NullableColumn::create(_release<DataColumn>(_column), _release<NullColumn>(_null_column));
    }

    // Same result as build(is_const), without its copy; see release_nullable_column() for what is handed over. The
    // builder must not be used afterwards.
    MutableColumnPtr release(bool is_const) && {
        if (is_const) {
            const size_t size = _column->size();
            if (_has_null) return ColumnHelper::create_const_null_column(size);
            return ConstColumn::create(_release<DataColumn>(_column), size);
        }
        if (_has_null) return std::move(*this).release_nullable_column();
        return _release<DataColumn>(_column);
    }

    void reserve(size_t size) {
        _column->reserve(size);
        _null_column->reserve(size);
    }

    void resize_uninitialized(size_t size) {
        _column->resize_uninitialized(size);
        _null_column->resize_uninitialized(size);
    }

    DataColumn* data_column_raw_ptr() { return _column.get(); }
    NullColumn* null_column_raw_ptr() { return _null_column.get(); }
    void set_has_null(bool v) { _has_null = v; }

    // Appends |size| strings at once, nulls[i] != 0 marking a NULL row.
    void append_strings(const Slice* slices, const uint8_t* nulls, size_t size,
                        bool has_null) requires std::is_same_v<DataColumn, BinaryColumn> {
        _column->append_strings(slices, size);
        auto& null_data = _null_column->get_data();
        null_data.insert(null_data.end(), nulls, nulls + size);
        _has_null = _has_null || has_null;
    }

protected:
    // Column::mutate(Ptr) reuses the column when this was its last reference, whatever enable_cow_optimization says.
    template <typename T>
    static MutableColumnPtr _release(typename T::WrappedPtr& column) {
        typename T::Ptr owned = std::move(static_cast<typename T::Ptr&>(column));
        return Column::mutate(std::move(owned));
    }

    typename DataColumn::WrappedPtr _column;
    NullColumn::WrappedPtr _null_column;
    bool _has_null;
};

// Collects the rows of a string result, each a slice of an input column or a NULL, and appends them to a
// ColumnBuilder at once: appending each row to a BinaryColumn costs calls that are not inlined. The slices must
// stay valid until flush_to(), so they may only point into columns that outlive it.
class BinaryResultCollector {
public:
    // The slices are written before they are read, so their storage is left uninitialized.
    explicit BinaryResultCollector(size_t num_rows)
            : _slices(std::allocator<Slice>().allocate(num_rows)), _capacity(num_rows) {
        raw::make_room(&_nulls, num_rows);
    }

    ~BinaryResultCollector() { std::allocator<Slice>().deallocate(_slices, _capacity); }

    BinaryResultCollector(const BinaryResultCollector&) = delete;
    BinaryResultCollector& operator=(const BinaryResultCollector&) = delete;

    ALWAYS_INLINE void append(const Slice& value) {
        DCHECK_LT(_size, _capacity);
        std::construct_at(_slices + _size, value);
        _nulls[_size] = 0;
        ++_size;
    }

    // As ColumnBuilder::append(value, is_null), the value is kept under a NULL flag too.
    ALWAYS_INLINE void append(const Slice& value, bool is_null) {
        DCHECK_LT(_size, _capacity);
        std::construct_at(_slices + _size, value);
        _nulls[_size] = is_null;
        _has_null = _has_null || is_null;
        ++_size;
    }

    ALWAYS_INLINE void append_null() {
        DCHECK_LT(_size, _capacity);
        std::construct_at(_slices + _size);
        _nulls[_size] = 1;
        _has_null = true;
        ++_size;
    }

    template <LogicalType Type>
    void flush_to(ColumnBuilder<Type>* builder) {
        builder->append_strings(_slices, _nulls.data(), _size, _has_null);
        _size = 0;
        _has_null = false;
    }

private:
    Slice* _slices;
    size_t _capacity;
    std::vector<uint8_t> _nulls;
    size_t _size = 0;
    bool _has_null = false;
};

class NullableBinaryColumnBuilder : public ColumnBuilder<TYPE_VARCHAR> {
public:
    using ColumnType = RunTimeColumnType<TYPE_VARCHAR>;
    using Offsets = ColumnType::Offsets;
    NullableBinaryColumnBuilder() : ColumnBuilder(nullptr) {
        _column = ColumnType::create();
        _null_column = NullColumn::create();
        _has_null = false;
    }

    // allocate enough room for offsets and null_column
    // reserve bytes_size bytes for Bytes. size of offsets
    // and null_column are deterministic, so proper memory
    // room can be allocated, but bytes' size is non-deterministic,
    // so just reserve moderate memory room. Offset slots are initialized so
    // scalar set() remains promotion-safe even when bytes_size is only an estimate.
    // null_columns should be zero-out(resize), just slot corresponding to null
    // elements is marked to 1.
    void resize(size_t num_rows, size_t bytes_size) {
        _column->get_bytes().reserve(bytes_size);
        auto& offsets = _column->get_offset();
        offsets.ensure_width_for_value(bytes_size);
        offsets.resize(num_rows + 1, 0);
        offsets.set(0, 0);
        _null_column->get_data().resize(num_rows);
    }

    // mark i-th resulting element is null
    void set_null(size_t i) {
        _has_null = true;
        Bytes& bytes = _column->get_bytes();
        Offsets& offsets = _column->get_offset();
        NullColumn::Container& nulls = _null_column->get_data();
        offsets.set(i + 1, bytes.size());
        nulls[i] = 1;
    }

    void append_empty(size_t i) {
        Bytes& bytes = _column->get_bytes();
        Offsets& offsets = _column->get_offset();
        offsets.set(i + 1, bytes.size());
    }

    void append(uint8_t* begin, uint8_t* end, size_t i) {
        Bytes& bytes = _column->get_bytes();
        Offsets& offsets = _column->get_offset();
        bytes.insert(bytes.end(), begin, end);
        offsets.set(i + 1, bytes.size());
    }
    // for concat and concat_ws, several columns are concatenated
    // together into a string, so append must be invoked as many times
    // as the number of evolving columns; however, the offset is updated
    // only once, so we split the append into append_partial and append_complete
    // as follows
    void append_partial(const uint8_t* begin, const uint8_t* end) {
        Bytes& bytes = _column->get_bytes();
        bytes.insert(bytes.end(), begin, end);
    }

    void append_partial(const Slice& slice) {
        const auto* begin = reinterpret_cast<const uint8_t*>(slice.data);
        const auto* end = begin + slice.size;

        append_partial(begin, end);
    }

    void append_complete(size_t i) {
        Bytes& bytes = _column->get_bytes();
        Offsets& offsets = _column->get_offset();
        offsets.set(i + 1, bytes.size());
    }

    // move current ptr backwards for n bytes, used in concat_ws
    void rewind(size_t n) {
        Bytes& bytes = _column->get_bytes();
        bytes.resize(bytes.size() - n);
    }

    NullColumn* get_null_column_raw_ptr() { return _null_column.get(); }

    NullColumn::Container& get_null_data() { return _null_column->get_data(); }

    // has_null = true means the finally resulting NullableColumn has nulls.
    void set_has_null(bool has_null) { _has_null = has_null; }

private:
};
} // namespace starrocks
