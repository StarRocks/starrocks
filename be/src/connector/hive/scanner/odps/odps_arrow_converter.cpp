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

#include "connector/hive/scanner/odps/odps_arrow_converter.h"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <arrow/api.h>
#include <arrow/util/decimal.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <functional>
#include <optional>
#include <string_view>
#include <unordered_map>

#include "base/decimal_types.h"
#include "base/time/timezone_utils.h"
#include "base/time/tz_offset_cache.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/arrow/arrow_to_starrocks_converter.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/decimalv3_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "common/statusor.h"
#include "connector/hive/scanner/odps/odps_map_key_deduplicator.h"
#include "runtime/descriptors_ext.h"
#include "types/date_value.h"
#include "types/time_types.h"
#include "types/timestamp_value.h"

namespace starrocks {
namespace {

StatusOr<size_t> target_index(const Chunk& chunk, SlotId slot) {
    const auto& indices = chunk.get_slot_id_to_index_map();
    auto it = indices.find(slot);
    if (it == indices.end()) {
        return Status::InvalidArgument("Missing ODPS target slot: " + std::to_string(slot));
    }
    return it->second;
}

// Only map_values() needs a key type that was removed from the projected slot.
bool needs_original_keys(const TypeDescriptor& type) {
    return (type.is_map_type() && type.children[0].is_unknown_type()) ||
           std::any_of(type.children.begin(), type.children.end(), needs_original_keys);
}

// Chunk reset retains cached string views. Invalidate once per output column, including
// children whose append is skipped because every parent is NULL or empty.
void invalidate_string_views(Column* column) {
    auto* data = ColumnHelper::get_data_column(column);
    if (data->is_binary()) {
        down_cast<BinaryColumn*>(data)->invalidate_slice_cache();
    } else if (data->is_array()) {
        invalidate_string_views(down_cast<ArrayColumn*>(data)->elements_column_raw_ptr());
    } else if (data->is_map()) {
        auto* map = down_cast<MapColumn*>(data);
        invalidate_string_views(map->keys_column_raw_ptr());
        invalidate_string_views(map->values_column_raw_ptr());
    } else if (data->is_struct()) {
        auto* record = down_cast<StructColumn*>(data);
        for (size_t i = 0; i < record->fields_size(); ++i) {
            invalidate_string_views(record->field_column_raw_ptr(i));
        }
    }
}

template <int64_t Units>
static Status append_datetime(const arrow::TimestampArray& values, size_t offset, size_t rows, const uint8_t* null_data,
                              const cctz::time_zone& timezone, TimestampColumn* timestamps) {
    const int64_t* input = values.raw_values() + offset;
    TzOffsetCache offsets;
    offsets.bind(timezone);
    TimestampValue null_value{};
    if (values.null_count() != 0) {
        null_value.from_unixtime(0, 0, timezone);
    }
    const size_t start = timestamps->size();
    timestamps->resize_uninitialized(start + rows);
    auto* output = timestamps->get_data().data() + start;
    for (size_t i = 0; i < rows; ++i) {
        if (null_data != nullptr && null_data[i] != 0) {
            output[i] = null_value;
            continue;
        }
        const int64_t value = input[i];
        int64_t seconds = value / Units;
        int64_t remainder = value % Units;
        if (remainder < 0) {
            --seconds;
            remainder += Units;
        }
        if (seconds >= INT32_MIN && seconds <= INT32_MAX) {
            output[i].set_timestamp(timestamp::of_epoch_second(seconds + offsets.offset_in_bound_zone(seconds),
                                                               remainder * (NANOSECS_PER_SEC / Units)));
            continue;
        }
        const auto civil = cctz::convert(cctz::time_point<cctz::sys_seconds>{cctz::seconds(seconds)}, timezone);
        if (civil.year() < 0 || civil.year() > 9999) {
            return Status::DataQualityError("ODPS Arrow timestamp is outside StarRocks range");
        }
        output[i] = TimestampValue::create(civil.year(), civil.month(), civil.day(), civil.hour(), civil.minute(),
                                           civil.second(), remainder * USECS_PER_SEC / Units);
    }
    return Status::OK();
}

using DatetimeAppender = decltype(&append_datetime<1>);

DatetimeAppender datetime_appender(arrow::TimeUnit::type unit) {
    switch (unit) {
    case arrow::TimeUnit::SECOND:
        return append_datetime<1>;
    case arrow::TimeUnit::MILLI:
        return append_datetime<1000>;
    case arrow::TimeUnit::MICRO:
        return append_datetime<1000000>;
    case arrow::TimeUnit::NANO:
        return append_datetime<1000000000>;
    }
    return nullptr;
}

} // namespace

using CancelCheck = std::function<bool()>;
constexpr size_t kCancelInterval = 4096;

// One node per projected column or nested field. Bind once per schema and append
// successive slices without repeating type checks or name lookups.
struct OdpsArrowConverter::ColumnBinding {
    Status bind(const arrow::DataType& source, const TypeDescriptor& target, const Column& column,
                const TypeDescriptor* table_type);
    Status append(const arrow::Array& array, size_t offset, size_t rows, Column* column, const CancelCheck& cancelled);
    int64_t scratch_bytes() const;

    int column_index = 0;

private:
    Status bind_decimal(const arrow::DecimalType& decimal, const TypeDescriptor& target);
    Status bind_map(const arrow::DataType& source, const TypeDescriptor& target, const Column& data,
                    const TypeDescriptor* table_type);
    Status bind_struct(const arrow::DataType& source, const TypeDescriptor& target, const Column& data,
                       const TypeDescriptor* table_type);
    Status append_map(const arrow::Array& array, size_t offset, size_t rows, Column* column,
                      const CancelCheck& cancelled);
    Status append_visible_runs(const arrow::Array& array, size_t offset, size_t rows, Column* data,
                               const uint8_t* nulls, const CancelCheck& cancelled);
    Status append_values(const arrow::Array& array, size_t offset, size_t rows, Column* column, uint8_t* null_data,
                         const CancelCheck& cancelled);

    template <typename ArrowList>
    Status append_list(const ArrowList& array, size_t offset, size_t rows, ArrayColumn* column,
                       const CancelCheck& cancelled);

    template <typename T>
    Status append_decimal(const arrow::Array& array, size_t offset, size_t rows, const uint8_t* null_data,
                          DecimalV3Column<T>* column) const;

    LogicalType _type = TYPE_UNKNOWN;
    int _precision = 0;
    int _scale = 0;
    DatetimeAppender _append_datetime = nullptr;
    cctz::time_zone _timezone;
    ConvertFunc _convert = nullptr;

    struct MapState {
        MutableColumnPtr pruned_keys;
        OdpsMapKeyDeduplicator dedup;
    };
    std::unique_ptr<MapState> _map;
    std::vector<ColumnBinding> _children;
};

OdpsArrowConverter::OdpsArrowConverter(std::vector<SlotDescriptor*> slots, const OdpsTableDescriptor* table)
        : _slots(std::move(slots)), _table(table) {}

OdpsArrowConverter::~OdpsArrowConverter() = default;

int64_t OdpsArrowConverter::ColumnBinding::scratch_bytes() const {
    int64_t bytes = 0;
    if (_map) {
        bytes = _map->dedup.scratch_bytes();
        if (_map->pruned_keys) bytes += _map->pruned_keys->memory_usage();
    }
    for (const auto& child : _children) bytes += child.scratch_bytes();
    return bytes;
}

int64_t OdpsArrowConverter::scratch_bytes() const {
    int64_t bytes = 0;
    for (const auto& binding : _bindings) bytes += binding.scratch_bytes();
    return bytes;
}

Status OdpsArrowConverter::convert(const arrow::RecordBatch& batch, int64_t offset, int64_t rows, Chunk* chunk,
                                   const CancelCheck& cancelled) {
    if (chunk == nullptr || chunk->num_rows() != 0 || offset < 0 || rows <= 0 || offset > batch.num_rows() ||
        rows > batch.num_rows() - offset) {
        return Status::InvalidArgument("Invalid ODPS Arrow batch range or projection");
    }
    if (_slots.empty()) {
        return Status::InvalidArgument("ODPS scan requires a physical column");
    }
    if (_schema.get() != batch.schema().get()) {
        if (!_schema || !_schema->Equals(*batch.schema())) {
            RETURN_IF_ERROR(bind_columns(*batch.schema(), *chunk));
        }
        _schema = batch.schema();
    }
    // A failed append can leave NULL flags, values and nested offsets at different sizes.
    // The scanner may still inspect num_rows() on error.
    CancelableDefer rollback([chunk] { chunk->reset(); });
    for (size_t i = 0; i < _bindings.size(); ++i) {
        auto& binding = _bindings[i];
        ASSIGN_OR_RETURN(auto index, target_index(*chunk, _slots[i]->id()));
        auto* column = chunk->get_column_raw_ptr_by_index(index);
        invalidate_string_views(column);
        auto status = binding.append(*batch.column(binding.column_index), offset, rows, column, cancelled);
        if (!status.ok()) return status.clone_and_prepend(_slots[i]->col_name());
    }
    rollback.cancel();
    return Status::OK();
}

Status OdpsArrowConverter::bind_columns(const arrow::Schema& schema, const Chunk& chunk) {
    std::vector<ColumnBinding> bindings;
    bindings.reserve(_slots.size());
    for (auto* slot : _slots) {
        const std::string name(slot->col_name());
        auto indices = schema.GetAllFieldIndices(name);
        if (indices.size() != 1) {
            return Status::DataQualityError("Missing or duplicate ODPS Arrow column: " + name);
        }
        ColumnBinding binding;
        binding.column_index = indices.front();
        ASSIGN_OR_RETURN(auto index, target_index(chunk, slot->id()));
        const auto& column = chunk.get_column_by_index(index);
        std::optional<TypeDescriptor> table_type;
        if (_table != nullptr && slot->type().is_complex_type() && needs_original_keys(slot->type())) {
            const auto& columns = _table->columns();
            auto it = std::find_if(columns.begin(), columns.end(),
                                   [slot](const TColumn& col) { return col.column_name == slot->col_name(); });
            if (it != columns.end() && it->__isset.type_desc) {
                table_type = TypeDescriptor::from_thrift(it->type_desc);
            }
        }
        RETURN_IF_ERROR(binding.bind(*schema.field(binding.column_index)->type(), slot->type(), *column,
                                     table_type ? &*table_type : nullptr)
                                .clone_and_prepend(name));
        bindings.push_back(std::move(binding));
    }
    _bindings = std::move(bindings);
    return Status::OK();
}

Status OdpsArrowConverter::ColumnBinding::bind(const arrow::DataType& source, const TypeDescriptor& target,
                                               const Column& column, const TypeDescriptor* table_type) {
    _type = target.type;
    if (target.is_unknown_type()) {
        return Status::OK();
    }
    if (table_type != nullptr && table_type->type != _type) {
        table_type = nullptr;
    }
    if (_type == TYPE_DECIMALV2) {
        return Status::NotSupported("ODPS native reader requires Decimal V3 for decimal columns (enable_decimal_v3)");
    }
    const auto& data = *ColumnHelper::get_data_column(&column);
    switch (source.id()) {
    case arrow::Type::NA:
        return column.is_nullable() ? Status::OK()
                                    : Status::DataQualityError("Null Arrow column for non-nullable slot");
    case arrow::Type::DICTIONARY:
        return Status::NotSupported("ODPS native reader does not support dictionary-encoded columns");
    case arrow::Type::BOOL:
        if (_type == TYPE_BOOLEAN) return Status::OK();
        break;
    case arrow::Type::INT8:
    case arrow::Type::INT16:
    case arrow::Type::INT32:
    case arrow::Type::INT64:
    case arrow::Type::FLOAT:
    case arrow::Type::DOUBLE:
        // Use SR's scalar mapping only for the exact physical types supported by ODPS.
        if (get_strict_type(source.id()) != _type) break;
        _convert = get_arrow_converter(source.id(), _type, column.is_nullable(), true);
        return _convert ? Status::OK()
                        : Status::NotSupported("Unsupported ODPS Arrow converter for " + target.debug_string());
    case arrow::Type::STRING:
    case arrow::Type::LARGE_STRING:
        if (_type == TYPE_CHAR || _type == TYPE_VARCHAR) return Status::OK();
        break;
    case arrow::Type::BINARY:
    case arrow::Type::LARGE_BINARY:
        if (_type == TYPE_VARBINARY) return Status::OK();
        break;
    case arrow::Type::DATE32:
        if (_type == TYPE_DATE) return Status::OK();
        break;
    case arrow::Type::TIMESTAMP:
        if (_type != TYPE_DATETIME) break;
        _timezone = TimezoneUtils::local_time_zone();
        _append_datetime = datetime_appender(down_cast<const arrow::TimestampType&>(source).unit());
        return _append_datetime ? Status::OK() : Status::DataQualityError("Unexpected ODPS Arrow timestamp unit");
    case arrow::Type::DECIMAL128:
    case arrow::Type::DECIMAL256: {
        const auto& decimal = down_cast<const arrow::DecimalType&>(source);
        // Tunnel may narrow legacy wide decimals exposed as VARCHAR to (38,18).
        if (_type == TYPE_VARCHAR &&
            (decimal.precision() > 38 || (decimal.precision() == 38 && decimal.scale() == 18))) {
            return Status::OK();
        }
        if (_type == TYPE_DECIMAL32 || _type == TYPE_DECIMAL64 || _type == TYPE_DECIMAL128) {
            return bind_decimal(decimal, target);
        }
        break;
    }
    case arrow::Type::LIST:
    case arrow::Type::LARGE_LIST:
    case arrow::Type::FIXED_SIZE_LIST:
        if (_type != TYPE_ARRAY) break;
        return _children.emplace_back()
                .bind(*source.field(0)->type(), target.children[0],
                      *down_cast<const ArrayColumn*>(&data)->elements_column(),
                      table_type == nullptr ? nullptr : &table_type->children[0])
                .clone_and_prepend("ARRAY element");
    case arrow::Type::MAP:
        if (_type == TYPE_MAP) return bind_map(source, target, data, table_type);
        break;
    case arrow::Type::STRUCT:
        if (_type == TYPE_STRUCT) return bind_struct(source, target, data, table_type);
        break;
    default:
        break;
    }
    return Status::DataQualityError("Unexpected ODPS Arrow type " + source.ToString() + " for " +
                                    target.debug_string());
}

Status OdpsArrowConverter::ColumnBinding::bind_decimal(const arrow::DecimalType& decimal,
                                                       const TypeDescriptor& target) {
    constexpr int max_precision = decimal_precision_limit<int128_t>;
    if (decimal.precision() > max_precision || target.precision > max_precision) {
        return Status::DataQualityError("ODPS decimal precision exceeds " + std::to_string(max_precision) + ": Arrow " +
                                        decimal.ToString() + ", target " + target.debug_string());
    }
    if (target.precision <= 0 || (_type == TYPE_DECIMAL32 && target.precision > decimal_precision_limit<int32_t>) ||
        (_type == TYPE_DECIMAL64 && target.precision > decimal_precision_limit<int64_t>)) {
        return Status::DataQualityError("Invalid ODPS decimal target precision for " + target.debug_string());
    }
    if (decimal.scale() < 0 || decimal.scale() > decimal.precision() || target.scale < 0 ||
        target.scale > target.precision) {
        return Status::DataQualityError("Invalid ODPS decimal scale: Arrow " + decimal.ToString() + ", target " +
                                        target.debug_string());
    }
    _precision = target.precision;
    _scale = target.scale;
    return Status::OK();
}

Status OdpsArrowConverter::ColumnBinding::bind_map(const arrow::DataType& source, const TypeDescriptor& target,
                                                   const Column& data, const TypeDescriptor* table_type) {
    _map = std::make_unique<MapState>();
    const auto& type = *down_cast<const arrow::MapType*>(&source);
    const auto& map = *down_cast<const MapColumn*>(&data);
    _children.resize(2);
    const auto* table_key = table_type == nullptr ? nullptr : &table_type->children[0];
    const auto* table_value = table_type == nullptr ? nullptr : &table_type->children[1];
    const TypeDescriptor* key = &target.children[0];
    if (key->is_unknown_type()) {
        // Values-only projections still need to apply the duplicate-key policy to the real keys.
        if (table_key == nullptr || table_key->is_unknown_type()) {
            return Status::InternalError("Missing original type for pruned ODPS map key");
        }
        key = table_key;
        _map->pruned_keys = ColumnHelper::create_column(*key, true);
    }
    const auto& keys = _map->pruned_keys ? *_map->pruned_keys : map.keys();
    RETURN_IF_ERROR(_children[0].bind(*type.key_type(), *key, keys, table_key).clone_and_prepend("MAP key"));
    return _children[1]
            .bind(*type.item_type(), target.children[1], *map.values_column(), table_value)
            .clone_and_prepend("MAP value");
}

Status OdpsArrowConverter::ColumnBinding::bind_struct(const arrow::DataType& source, const TypeDescriptor& target,
                                                      const Column& data, const TypeDescriptor* table_type) {
    const auto& type = *down_cast<const arrow::StructType*>(&source);
    const auto& record = down_cast<const StructColumn&>(data);
    std::unordered_map<std::string, int> field_indices;
    field_indices.reserve(type.num_fields());
    for (int i = 0; i < type.num_fields(); ++i) {
        const auto& name = type.field(i)->name();
        if (!field_indices.emplace(absl::AsciiStrToLower(name), i).second) {
            return Status::DataQualityError("Duplicate ODPS Arrow STRUCT field ignoring case: " + name);
        }
    }
    _children.resize(target.children.size());
    for (size_t i = 0; i < _children.size(); ++i) {
        const auto it = field_indices.find(absl::AsciiStrToLower(target.field_names[i]));
        if (it == field_indices.end()) {
            return Status::DataQualityError("Missing ODPS Arrow STRUCT field: " + target.field_names[i]);
        }
        const int index = it->second;
        _children[i].column_index = index;
        const TypeDescriptor* table_field = nullptr;
        if (table_type != nullptr && target.children[i].is_complex_type()) {
            auto table_it =
                    std::find_if(table_type->field_names.begin(), table_type->field_names.end(),
                                 [&](const auto& name) { return absl::EqualsIgnoreCase(name, target.field_names[i]); });
            if (table_it != table_type->field_names.end()) {
                table_field = &table_type->children[table_it - table_type->field_names.begin()];
            }
        }
        RETURN_IF_ERROR(_children[i]
                                .bind(*type.field(index)->type(), target.children[i], *record.field_column_raw_ptr(i),
                                      table_field)
                                .clone_and_prepend(target.field_names[i]));
    }
    return Status::OK();
}

// Arrow packs both bitmaps LSB first. Only validity needs inversion: SR stores 1 for NULL.
// Return whether any output flag is set, ignoring bits outside this slice.
static bool unpack_bitmap(const uint8_t* bitmap, size_t start, size_t rows, uint8_t* out, bool invert) {
    static constexpr auto flags = [] {
        std::array<std::array<uint8_t, 8>, 256> table{};
        for (size_t b = 0; b < table.size(); ++b) {
            for (size_t i = 0; i < 8; ++i) table[b][i] = (b >> i) & 1;
        }
        return table;
    }();

    const uint8_t mask = invert ? 0xff : 0;
    auto bit = [&](size_t pos) { return flags[bitmap[pos / 8] ^ mask][pos % 8]; };
    uint8_t any = 0;
    size_t i = 0;
    for (; i < rows && (start + i) % 8 != 0; ++i) {
        out[i] = bit(start + i);
        any |= out[i];
    }
    for (; i + 8 <= rows; i += 8) {
        const uint8_t bits = bitmap[(start + i) / 8] ^ mask;
        std::memcpy(out + i, flags[bits].data(), 8);
        any |= bits;
    }
    for (; i < rows; ++i) {
        out[i] = bit(start + i);
        any |= out[i];
    }
    return any != 0;
}

Status OdpsArrowConverter::ColumnBinding::append(const arrow::Array& array, size_t offset, size_t rows, Column* column,
                                                 const CancelCheck& cancelled) {
    // A single parent can contain far more child values than an SR chunk.
    while (rows > kCancelInterval && cancelled) {
        RETURN_IF_ERROR(append(array, offset, kCancelInterval, column, cancelled));
        if (cancelled()) return Status::Cancelled("ODPS scan cancelled");
        offset += kCancelInterval;
        rows -= kCancelInterval;
    }
    if (rows == 0) {
        return Status::OK();
    }
    if (_type == TYPE_UNKNOWN) {
        column->append_default(rows);
        return Status::OK();
    }
    if (array.type_id() == arrow::Type::NA) {
        return column->append_nulls(rows) ? Status::OK() : Status::DataQualityError("Unexpected ODPS NULL");
    }
    if (!column->is_nullable()) {
        if (array.null_count() != 0) {
            for (size_t i = offset; i < offset + rows; ++i) {
                if (array.IsNull(i)) return Status::DataQualityError("Unexpected ODPS NULL in non-nullable slot");
            }
        }
        return append_values(array, offset, rows, column, nullptr, cancelled);
    }

    auto* nullable = down_cast<NullableColumn*>(column);
    auto* nulls = nullable->null_column_raw_ptr();
    auto* data = nullable->data_column_raw_ptr();
    const size_t start = nullable->size();
    if (array.null_count() == 0) {
        nulls->get_data().resize(start + rows, 0);
    } else {
        nulls->resize_uninitialized(start + rows);
        auto* flags = nulls->get_data().data() + start;
        if (unpack_bitmap(array.null_bitmap_data(), array.offset() + offset, rows, flags, /*invert=*/true)) {
            nullable->set_has_null(true);
            if (_type == TYPE_ARRAY || _type == TYPE_MAP || _type == TYPE_STRUCT) {
                return append_visible_runs(array, offset, rows, data, flags, cancelled);
            }
        }
    }
    return append_values(array, offset, rows, data, nulls->get_data().data() + start, cancelled);
}

static bool empty_child_range(const arrow::Array& array, size_t row) {
    switch (array.type_id()) {
    case arrow::Type::LIST:
    case arrow::Type::MAP: {
        const auto& list = down_cast<const arrow::ListArray&>(array);
        return list.value_offset(row) == list.value_offset(row + 1);
    }
    case arrow::Type::LARGE_LIST: {
        const auto& list = down_cast<const arrow::LargeListArray&>(array);
        return list.value_offset(row) == list.value_offset(row + 1);
    }
    default:
        return false;
    }
}

// Ignore children hidden by NULL parents. Repeated offsets already represent an empty
// list or map, so those NULLs can stay in the bulk conversion.
Status OdpsArrowConverter::ColumnBinding::append_visible_runs(const arrow::Array& array, size_t offset, size_t rows,
                                                              Column* data, const uint8_t* nulls,
                                                              const CancelCheck& cancelled) {
    size_t first = 0;
    for (size_t i = 0; i < rows; ++i) {
        if (!nulls[i] || empty_child_range(array, offset + i)) continue;
        if (first < i) {
            RETURN_IF_ERROR(append_values(array, offset + first, i - first, data, nullptr, cancelled));
        }
        data->append_default();
        first = i + 1;
    }
    return first == rows ? Status::OK() : append_values(array, offset + first, rows - first, data, nullptr, cancelled);
}

namespace {

struct ChildRange {
    size_t first;
    size_t count;
};

// The caller checked both endpoints. Monotonicity then bounds every offset.
// Use unsigned arithmetic even for malformed input and reject the entire slice on error.
template <typename ArrowArray, typename Offset>
bool copy_offsets(const ArrowArray& input, size_t offset, size_t rows, uint32_t base, Offset* __restrict out) {
    const auto first = input.value_offset(offset);
    bool invalid = false;
    for (size_t i = 0; i < rows; ++i) {
        const auto next = input.value_offset(offset + i + 1);
        invalid |= next < input.value_offset(offset + i);
        out[i] = base + (static_cast<uint64_t>(next) - static_cast<uint64_t>(first));
    }
    return !invalid;
}

template <typename ArrowList>
static StatusOr<ChildRange> append_offsets(const ArrowList& input, size_t offset, size_t rows, int64_t child_size,
                                           UInt32Column* output, uint32_t limit) {
    const auto first = input.value_offset(offset);
    const auto end = input.value_offset(offset + rows);
    auto& offsets = output->get_data();
    const auto base = offsets.back();
    if (first < 0 || end < first || end > child_size || base > limit || end - first > limit - base) {
        return Status::DataQualityError("Invalid ODPS Arrow container offsets");
    }
    const size_t start = offsets.size();
    output->resize_uninitialized(start + rows);
    if (!copy_offsets(input, offset, rows, base, offsets.data() + start)) {
        return Status::DataQualityError("Non-monotonic ODPS Arrow container offsets");
    }
    return ChildRange{static_cast<size_t>(first), static_cast<size_t>(end - first)};
}

} // namespace

template <typename ArrowList>
Status OdpsArrowConverter::ColumnBinding::append_list(const ArrowList& array, size_t offset, size_t rows,
                                                      ArrayColumn* column, const CancelCheck& cancelled) {
    ASSIGN_OR_RETURN(auto range, append_offsets(array, offset, rows, array.values()->length(),
                                                column->offsets_column_raw_ptr(), UINT32_MAX));
    return _children[0]
            .append(*array.values(), range.first, range.count, column->elements_column_raw_ptr(), cancelled)
            .clone_and_prepend("ARRAY element");
}

Status OdpsArrowConverter::ColumnBinding::append_map(const arrow::Array& array, size_t offset, size_t rows,
                                                     Column* column, const CancelCheck& cancelled) {
    const auto& entries = down_cast<const arrow::MapArray&>(array);
    auto* map = down_cast<MapColumn*>(column);
    const size_t first_row = map->size();
    const auto child_size = std::min(entries.keys()->length(), entries.items()->length());
    ASSIGN_OR_RETURN(auto range,
                     append_offsets(entries, offset, rows, child_size, map->offsets_column_raw_ptr(), INT32_MAX));

    auto* scratch = _map->pruned_keys.get();
    // The scratch column is outside the chunk's rollback, including on allocation failure.
    DeferOp reset_keys([scratch] {
        if (scratch) scratch->reset_column();
    });
    auto* keys = scratch ? scratch : map->keys_column_raw_ptr();
    RETURN_IF_ERROR(_children[0]
                            .append(*entries.keys(), range.first, range.count, keys, cancelled)
                            .clone_and_prepend("MAP key"));
    RETURN_IF_ERROR(_children[1]
                            .append(*entries.items(), range.first, range.count, map->values_column_raw_ptr(), cancelled)
                            .clone_and_prepend("MAP value"));
    const int64_t* source_timestamps = nullptr;
    if (range.count > 1 && entries.keys()->type_id() == arrow::Type::TIMESTAMP) {
        source_timestamps = down_cast<const arrow::TimestampArray*>(entries.keys().get())->raw_values() + range.first;
    }
    RETURN_IF_ERROR(_map->dedup.apply(map, first_row, scratch, _children[0]._type, source_timestamps, cancelled));
    if (scratch) {
        map->keys_column_raw_ptr()->append_default(map->values().size() - map->keys().size());
    }
    return Status::OK();
}

// Only Decimal256 storage or a scale change needs wide arithmetic. Check the
// destination precision before extracting the low 128 bits, including for negative values.
static StatusOr<int128_t> convert_wide_decimal(arrow::Decimal256 value, int source_scale, int scale, int precision) {
    if (source_scale != scale) {
        // At most 38 source digits plus 38 new places fit in Decimal256.
        if (!value.FitsInPrecision(38)) return Status::DataQualityError("ODPS Arrow decimal exceeds source precision");
        auto scaled = value.Rescale(source_scale, scale);
        if (!scaled.ok()) return Status::DataQualityError("Inexact ODPS Arrow decimal rescale");
        value = *scaled;
    }
    if (!value.FitsInPrecision(precision)) {
        return Status::DataQualityError("ODPS Arrow decimal exceeds StarRocks precision");
    }
    const auto words = value.little_endian_array();
    return static_cast<int128_t>(static_cast<uint128_t>(words[0]) | (static_cast<uint128_t>(words[1]) << 64));
}

template <typename T>
Status OdpsArrowConverter::ColumnBinding::append_decimal(const arrow::Array& array, size_t offset, size_t rows,
                                                         const uint8_t* null_data, DecimalV3Column<T>* column) const {
    const auto& values = down_cast<const arrow::FixedSizeBinaryArray&>(array);
    const size_t start = column->size();
    column->resize_uninitialized(start + rows);
    auto* output = column->get_data().data() + start;
    const int source_scale = down_cast<const arrow::DecimalType*>(array.type().get())->scale();
    const bool is_decimal128 = array.type_id() == arrow::Type::DECIMAL128;
    const bool same_scale_128 = is_decimal128 && source_scale == _scale;
    const int128_t limit = get_scale_factor<int128_t>(_precision);
    if (same_scale_128 && sizeof(T) == sizeof(int128_t)) {
        std::memcpy(output, values.GetValue(offset), rows * sizeof(T));
        for (size_t i = 0; i < rows; ++i) {
            if ((output[i] <= -limit || output[i] >= limit) && (!null_data || !null_data[i])) {
                return Status::DataQualityError("ODPS Arrow decimal exceeds StarRocks precision");
            }
        }
        return Status::OK();
    }

    for (size_t i = 0; i < rows; ++i) {
        if (null_data && null_data[i]) {
            output[i] = 0;
            continue;
        }
        const auto* input = values.GetValue(offset + i);
        int128_t value;
        if (same_scale_128) {
            // The source buffer may not be 16-byte aligned.
            std::memcpy(&value, input, sizeof(value));
            if (value <= -limit || value >= limit) {
                return Status::DataQualityError("ODPS Arrow decimal exceeds StarRocks precision");
            }
        } else {
            auto wide = is_decimal128 ? arrow::Decimal256(arrow::Decimal128(input)) : arrow::Decimal256(input);
            ASSIGN_OR_RETURN(value, convert_wide_decimal(wide, source_scale, _scale, _precision));
        }
        output[i] = static_cast<T>(value);
    }
    return Status::OK();
}

// The SDK strips fractional trailing zeros before JNI calls BigDecimal.toString().
// Keep Arrow's scientific notation for small values, trimming only the mantissa.
template <typename Decimal>
static std::string legacy_decimal_string(const Decimal& value, int32_t scale) {
    if (value == Decimal(0)) {
        return "0";
    }
    auto text = value.ToString(scale);
    const auto dot = text.find('.');
    if (dot != std::string::npos) {
        auto end = text.find('E', dot);
        if (end == std::string::npos) {
            end = text.size();
        }
        const auto last = text.find_last_not_of('0', end - 1);
        const auto keep = last == dot ? dot : last + 1;
        text.erase(keep, end - keep);
    }
    return text;
}

static Status append_decimal_string(const arrow::Array& array, size_t offset, size_t rows, BinaryColumn* strings) {
    const auto& values = down_cast<const arrow::FixedSizeBinaryArray&>(array);
    const auto& type = *array.type();
    const auto scale = down_cast<const arrow::DecimalType&>(type).scale();
    for (size_t i = offset; i < offset + rows; ++i) {
        if (values.IsNull(i)) {
            strings->append_default();
            continue;
        }
        auto text = array.type_id() == arrow::Type::DECIMAL128
                            ? legacy_decimal_string(arrow::Decimal128(values.GetValue(i)), scale)
                            : legacy_decimal_string(arrow::Decimal256(values.GetValue(i)), scale);
        strings->append_string(text);
    }
    return Status::OK();
}

template <typename ArrowBinary>
static Status append_binary(const ArrowBinary& array, size_t offset, size_t rows, BinaryColumn* column, bool trim) {
    const auto first = array.value_offset(offset);
    const auto end = array.value_offset(offset + rows);
    auto& bytes = column->get_bytes();
    const size_t base = bytes.size();
    if (first < 0 || end < first || base > UINT32_MAX || static_cast<uint64_t>(end - first) > UINT32_MAX - base) {
        return Status::DataQualityError("Invalid ODPS binary offsets");
    }
    // SR hashes a single string with a signed 32-bit length. A LargeBinary slice can
    // exceed that size across many values, so only inspect lengths for such slices.
    if (end - first > INT32_MAX) {
        for (size_t i = offset; i < offset + rows; ++i) {
            const auto length =
                    static_cast<uint64_t>(array.value_offset(i + 1)) - static_cast<uint64_t>(array.value_offset(i));
            if (length > INT32_MAX) {
                return Status::DataQualityError("ODPS binary value exceeds INT32_MAX bytes");
            }
        }
    }
    if (end > 0 && (!array.value_data() || end > array.value_data()->size())) {
        return Status::DataQualityError("ODPS binary offset outside data buffer");
    }
    if (trim) {
        // The Java reader strips trailing ASCII whitespace from CHAR with the regex \s+$.
        for (size_t i = offset; i < offset + rows; ++i) {
            if (array.IsNull(i)) {
                column->append_default();
                continue;
            }
            if (array.value_offset(i) < first || array.value_offset(i + 1) > end ||
                array.value_offset(i) > array.value_offset(i + 1)) {
                return Status::DataQualityError("Invalid ODPS CHAR offsets");
            }
            auto value = array.GetView(i);
            const size_t len = value.find_last_not_of(" \t\n\x0b\f\r") + 1;
            column->append(Slice(value.data(), len));
        }
        return Status::OK();
    }
    if (end > first) {
        const auto* data = array.value_data()->data();
        bytes.insert(bytes.end(), data + first, data + end);
    }
    auto& offsets = column->get_offset();
    const size_t start = offsets.size();
    offsets.resize_uninitialized(start + rows, bytes.size());
    bool valid = offsets.visit_storage(
            [&](auto& storage) { return copy_offsets(array, offset, rows, base, storage.data() + start); });
    if (!valid) return Status::DataQualityError("Non-monotonic ODPS binary offsets");
    return Status::OK();
}

static Status append_date(const arrow::Date32Array& values, size_t offset, size_t rows, const uint8_t* null_data,
                          DateColumn* dates) {
    constexpr int32_t min_day = date::MIN_DATE - date::UNIX_EPOCH_JULIAN;
    constexpr int32_t max_day = date::MAX_DATE - date::UNIX_EPOCH_JULIAN;
    // Nullable slots also have a NULL column when every Arrow value is valid.
    if (values.null_count() == 0) null_data = nullptr;
    const auto* input = values.raw_values() + offset;
    const size_t start = dates->size();
    dates->resize_uninitialized(start + rows);
    auto* __restrict output = dates->get_data().data() + start;
    // Use a 32-bit reduction so the range check can vectorize with the Date32 values.
    uint32_t invalid = 0;
    for (size_t i = 0; i < rows; ++i) {
        const int32_t days = null_data && null_data[i] ? 0 : input[i];
        const bool valid = days >= min_day && days <= max_day;
        invalid |= !valid;
        // Keep the epoch addition safe even for INT32_MAX. Conversion rolls back the whole chunk on error.
        output[i] = DateValue::from_days_since_unix_epoch(valid ? days : 0);
    }
    if (invalid) return Status::DataQualityError("ODPS Arrow date is outside StarRocks range");
    return Status::OK();
}

Status OdpsArrowConverter::ColumnBinding::append_values(const arrow::Array& array, size_t offset, size_t rows,
                                                        Column* column, uint8_t* null_data,
                                                        const CancelCheck& cancelled) {
    switch (_type) {
    case TYPE_BOOLEAN: {
        auto* values = down_cast<BooleanColumn*>(column);
        const size_t start = values->size();
        values->resize_uninitialized(start + rows);
        const auto& input = down_cast<const arrow::BooleanArray&>(array);
        unpack_bitmap(input.values()->data(), input.offset() + offset, rows, values->get_data().data() + start,
                      /*invert=*/false);
        return Status::OK();
    }
    case TYPE_ARRAY: {
        auto* list = down_cast<ArrayColumn*>(column);
        if (array.type_id() == arrow::Type::LIST) {
            return append_list(down_cast<const arrow::ListArray&>(array), offset, rows, list, cancelled);
        }
        if (array.type_id() == arrow::Type::LARGE_LIST) {
            return append_list(down_cast<const arrow::LargeListArray&>(array), offset, rows, list, cancelled);
        }
        return append_list(down_cast<const arrow::FixedSizeListArray&>(array), offset, rows, list, cancelled);
    }
    case TYPE_MAP:
        return append_map(array, offset, rows, column, cancelled);
    case TYPE_STRUCT: {
        const auto& record = down_cast<const arrow::StructArray&>(array);
        auto* output = down_cast<StructColumn*>(column);
        for (size_t i = 0; i < _children.size(); ++i) {
            auto& child = _children[i];
            auto status = child.append(*record.field(child.column_index), offset, rows, output->field_column_raw_ptr(i),
                                       cancelled);
            if (!status.ok()) return status.clone_and_prepend(record.type()->field(child.column_index)->name());
        }
        return Status::OK();
    }
    case TYPE_CHAR:
    case TYPE_VARCHAR:
    case TYPE_VARBINARY: {
        auto* strings = down_cast<BinaryColumn*>(column);
        if (array.type_id() == arrow::Type::DECIMAL128 || array.type_id() == arrow::Type::DECIMAL256) {
            return append_decimal_string(array, offset, rows, strings);
        }
        if (array.type_id() == arrow::Type::LARGE_BINARY || array.type_id() == arrow::Type::LARGE_STRING) {
            return append_binary(down_cast<const arrow::LargeBinaryArray&>(array), offset, rows, strings,
                                 _type == TYPE_CHAR);
        }
        return append_binary(down_cast<const arrow::BinaryArray&>(array), offset, rows, strings, _type == TYPE_CHAR);
    }
    case TYPE_DATE:
        return append_date(down_cast<const arrow::Date32Array&>(array), offset, rows, null_data,
                           down_cast<DateColumn*>(column));
    case TYPE_DATETIME:
        return _append_datetime(down_cast<const arrow::TimestampArray&>(array), offset, rows, null_data, _timezone,
                                down_cast<TimestampColumn*>(column));
    case TYPE_DECIMAL32:
        return append_decimal(array, offset, rows, null_data, down_cast<Decimal32Column*>(column));
    case TYPE_DECIMAL64:
        return append_decimal(array, offset, rows, null_data, down_cast<Decimal64Column*>(column));
    case TYPE_DECIMAL128:
        return append_decimal(array, offset, rows, null_data, down_cast<Decimal128Column*>(column));
    default: {
        const size_t start = column->size();
        return _convert(&array, offset, rows, column, start, null_data, nullptr, nullptr, nullptr);
    }
    }
}

} // namespace starrocks
