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

#include "connector/lance/lance_native_reader.h"

#include <arrow/array/array_nested.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/float16.h>

#include <algorithm>

#include "column/arrow/arrow_to_starrocks_converter.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "exprs/expr.h"
#include "formats/arrow/arrow_column_converter.h"
#include "gen_cpp/CloudConfiguration_types.h"
#include "runtime/descriptors.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"
#include "types/decimalv2_value.h"
#include "types/value_generator.h"

namespace starrocks {
namespace {
SrLanceString to_lance_string(std::string_view value) {
    return {value.data(), value.size()};
}
bool is_cancelled(void* context) {
    return static_cast<RuntimeState*>(context)->is_cancelled();
}
Status lance_error_status(char* error) {
    std::string message = error == nullptr ? "Unknown Lance reader error" : error;
    sr_lance_free_error(error);
    return Status::IOError(message);
}

// The SDK flattens a projected path into a column with the path as its literal alias.
// A nullable struct needs its own validity bitmap, which cannot be inferred from its children.
bool project_struct_fields(const SlotDescriptor& slot) {
    return !slot.is_nullable() && slot.type().type == TYPE_STRUCT && !slot.type().field_names.empty();
}

std::string path_segment(std::string_view name) {
    if (name != "*" && name.find_first_of(".`") == std::string_view::npos) return std::string(name);
    std::string quoted = "`";
    for (char c : name) {
        if (c == '`') quoted += '`';
        quoted += c;
    }
    return quoted + '`';
}

StatusOr<std::shared_ptr<arrow::Array>> projected_column(const arrow::RecordBatch& batch, const SlotDescriptor& slot) {
    const auto name = path_segment(slot.col_name());
    if (!project_struct_fields(slot)) {
        auto array = batch.GetColumnByName(name);
        if (array == nullptr) return Status::InternalError("Missing projected Lance column: " + name);
        return array;
    }
    // Restore the slot shape without copying any values or discarding child nulls. Arrays and
    // deeper structs are requested as a unit so they retain their own offsets and validity.
    const auto& fields = slot.type().field_names;
    std::vector<std::shared_ptr<arrow::Array>> children;
    children.reserve(fields.size());
    for (const auto& field : fields) {
        const auto path = name + "." + path_segment(field);
        auto child = batch.GetColumnByName(path);
        if (child == nullptr) return Status::InternalError("Missing projected Lance field: " + path);
        children.emplace_back(std::move(child));
    }
    auto result = arrow::StructArray::Make(children, fields);
    if (!result.ok()) return Status::DataQualityError("Invalid projected Lance struct: " + result.status().ToString());
    return std::shared_ptr<arrow::Array>(std::move(result).ValueOrDie());
}

// Build the conversion plan in descriptor order. The struct converter reads arrays
// by field name, while the generic plan builder pairs the source types positionally.
StatusOr<std::shared_ptr<arrow::DataType>> project_lance_type(const std::shared_ptr<arrow::DataType>& source,
                                                              const TypeDescriptor& target) {
    if (source->id() == arrow::Type::DICTIONARY) {
        const auto& dict_type = static_cast<const arrow::DictionaryType&>(*source);
        ASSIGN_OR_RETURN(auto value_type, project_lance_type(dict_type.value_type(), target));
        return arrow::dictionary(dict_type.index_type(), std::move(value_type), dict_type.ordered());
    }
    if (target.type == TYPE_STRUCT && source->id() == arrow::Type::STRUCT) {
        const auto& struct_type = static_cast<const arrow::StructType&>(*source);
        std::vector<std::shared_ptr<arrow::Field>> fields;
        for (size_t i = 0; i < target.children.size(); ++i) {
            auto field = struct_type.GetFieldByName(target.field_names[i]);
            if (field == nullptr) {
                return Status::DataQualityError("Missing projected Lance struct field: " + target.field_names[i]);
            }
            ASSIGN_OR_RETURN(auto child, project_lance_type(field->type(), target.children[i]));
            fields.push_back(field->WithType(std::move(child)));
        }
        return arrow::struct_(std::move(fields));
    }
    if (target.type == TYPE_ARRAY && target.children.size() == 1 &&
        (source->id() == arrow::Type::LIST || source->id() == arrow::Type::LARGE_LIST ||
         source->id() == arrow::Type::FIXED_SIZE_LIST)) {
        ASSIGN_OR_RETURN(auto child, project_lance_type(source->field(0)->type(), target.children[0]));
        auto field = source->field(0)->WithType(std::move(child));
        if (source->id() == arrow::Type::LIST) return arrow::list(std::move(field));
        if (source->id() == arrow::Type::LARGE_LIST) return arrow::large_list(std::move(field));
        return arrow::fixed_size_list(std::move(field),
                                      static_cast<const arrow::FixedSizeListType&>(*source).list_size());
    }
    // Plan a decimal destination directly; the generic UInt64 fallback uses signed BIGINT.
    // configure_lance_conversion installs the matching Lance-only unsigned leaf converter.
    if (source->id() == arrow::Type::UINT64 && target.type == TYPE_DECIMAL128) {
        return arrow::decimal128(20, 0);
    }
    return source;
}
// Reject incompatible external schemas before the load converter can insert a
// permissive fallback cast or hide a nested conversion failure in a child filter.
Status validate_lance_type(const arrow::DataType* source, const TypeDescriptor& target) {
    if (source->id() == arrow::Type::DICTIONARY) {
        return validate_lance_type(static_cast<const arrow::DictionaryType*>(source)->value_type().get(), target);
    }
    if (target.type == TYPE_ARRAY && target.children.size() == 1 &&
        (source->id() == arrow::Type::LIST || source->id() == arrow::Type::LARGE_LIST ||
         source->id() == arrow::Type::FIXED_SIZE_LIST)) {
        return validate_lance_type(source->field(0)->type().get(), target.children[0]);
    }
    if (target.type == TYPE_STRUCT && source->id() == arrow::Type::STRUCT) {
        const auto* struct_type = static_cast<const arrow::StructType*>(source);
        for (size_t i = 0; i < target.children.size(); ++i) {
            auto field = struct_type->GetFieldByName(target.field_names[i]);
            if (field == nullptr) {
                return Status::DataQualityError("Missing projected Lance struct field: " + target.field_names[i]);
            }
            RETURN_IF_ERROR(validate_lance_type(field->type().get(), target.children[i]));
        }
        return Status::OK();
    }
    const auto source_id = source->id();
    const bool target_decimal = target.type == TYPE_DECIMALV2 || target.type == TYPE_DECIMAL32 ||
                                target.type == TYPE_DECIMAL64 || target.type == TYPE_DECIMAL128;
    if (source_id == arrow::Type::DECIMAL128 && target_decimal) {
        const auto* decimal = static_cast<const arrow::Decimal128Type*>(source);
        if (target.type == TYPE_DECIMALV2 && decimal->scale() > DecimalV2Value::SCALE) {
            return Status::DataQualityError("Lance decimal scale exceeds DecimalV2's maximum of 9");
        }
        if (target.type == TYPE_DECIMALV2 &&
            decimal->precision() - decimal->scale() > DecimalV2Value::PRECISION - DecimalV2Value::SCALE) {
            return Status::DataQualityError("Lance decimal exceeds DecimalV2's maximum of 18 integer digits");
        }
        if (decimal->scale() == target.scale && decimal->precision() <= target.precision) {
            return Status::OK();
        }
        return Status::DataQualityError("Lance decimal schema exceeds the projected precision or changes scale");
    }
    // FE widens UInt64 to DECIMAL(20,0) to retain its entire unsigned range.
    if (source_id == arrow::Type::UINT64 && target.type == TYPE_DECIMAL128 && target.precision >= 20 &&
        target.scale == 0) {
        return Status::OK();
    }
    bool compatible = false;
    switch (target.type) {
    case TYPE_BOOLEAN:
        compatible = source_id == arrow::Type::BOOL;
        break;
    case TYPE_FLOAT:
        compatible = source_id == arrow::Type::HALF_FLOAT || source_id == arrow::Type::FLOAT;
        break;
    case TYPE_DOUBLE:
        compatible = source_id == arrow::Type::HALF_FLOAT || source_id == arrow::Type::FLOAT ||
                     source_id == arrow::Type::DOUBLE;
        break;
    case TYPE_VARCHAR:
        compatible = source_id == arrow::Type::STRING || source_id == arrow::Type::LARGE_STRING;
        break;
    case TYPE_VARBINARY:
        compatible = source_id == arrow::Type::BINARY || source_id == arrow::Type::LARGE_BINARY;
        break;
    case TYPE_DATE:
    case TYPE_DATETIME:
        compatible = source_id == arrow::Type::DATE32 || source_id == arrow::Type::DATE64 ||
                     source_id == arrow::Type::TIMESTAMP;
        break;
    default:
        break;
    }
    if (compatible) return Status::OK();
    const auto incompatible = Status::DataQualityError("Lance source type does not match the projected column type");
    int target_bits;
    switch (target.type) {
    case TYPE_TINYINT:
        target_bits = 8;
        break;
    case TYPE_SMALLINT:
        target_bits = 16;
        break;
    case TYPE_INT:
        target_bits = 32;
        break;
    case TYPE_BIGINT:
        target_bits = 64;
        break;
    case TYPE_LARGEINT:
        target_bits = 128;
        break;
    default:
        return incompatible;
    }
    int source_bits;
    switch (source->id()) {
    case arrow::Type::INT8:
        source_bits = 8;
        break;
    case arrow::Type::UINT8:
        source_bits = 9;
        break;
    case arrow::Type::INT16:
        source_bits = 16;
        break;
    case arrow::Type::UINT16:
        source_bits = 17;
        break;
    case arrow::Type::INT32:
        source_bits = 32;
        break;
    case arrow::Type::UINT32:
        source_bits = 33;
        break;
    case arrow::Type::INT64:
        source_bits = 64;
        break;
    case arrow::Type::UINT64:
        source_bits = 65;
        break;
    default:
        return incompatible;
    }
    if (source_bits > target_bits) {
        return Status::DataQualityError("Lance integer type exceeds the projected column width");
    }
    return Status::OK();
}
// Preserve the Lance reader's UTC/floor semantics, including sub-second values
// before the epoch. Generic load converters use source timezones and truncation.
template <LogicalType LT>
Status convert_lance_temporal(const arrow::Array* array, size_t start, size_t count, Column* column, size_t destination,
                              uint8_t* nulls, Filter*, ArrowConvertContext*, ConvertFuncTree*) {
    int64_t units = 1000;
    if (array->type_id() == arrow::Type::TIMESTAMP) {
        switch (static_cast<const arrow::TimestampType*>(array->type().get())->unit()) {
        case arrow::TimeUnit::SECOND:
            units = 1;
            break;
        case arrow::TimeUnit::MILLI:
            units = 1000;
            break;
        case arrow::TimeUnit::MICRO:
            units = 1000000;
            break;
        case arrow::TimeUnit::NANO:
            units = 1000000000;
            break;
        }
    }
    auto& values = static_cast<RunTimeColumnType<LT>*>(column)->get_data();
    values.resize(destination + count);
    for (size_t i = 0; i < count; ++i) {
        if ((nulls != nullptr && nulls[i] != 0) || array->IsNull(start + i)) {
            values[destination + i] = DefaultValueGenerator<RunTimeCppType<LT>>::next_value();
            continue;
        }
        int64_t value;
        if (array->type_id() == arrow::Type::DATE32) {
            // Widen before converting days to milliseconds, then apply the same range check.
            value = static_cast<int64_t>(static_cast<const arrow::Date32Array*>(array)->Value(start + i)) * 86400000;
        } else if (array->type_id() == arrow::Type::DATE64) {
            value = static_cast<const arrow::Date64Array*>(array)->Value(start + i);
        } else {
            value = static_cast<const arrow::TimestampArray*>(array)->Value(start + i);
        }
        int64_t seconds = value / units;
        int64_t fraction = value % units;
        if (fraction < 0) {
            --seconds;
            fraction += units;
        }
        // StarRocks DATE/DATETIME support years 0000 through 9999.
        if (seconds < -62167219200LL || seconds > 253402300799LL) {
            return Status::DataQualityError("Lance timestamp is outside the supported date range");
        }
        TimestampValue timestamp;
        timestamp.from_unix_second(seconds, fraction * 1000000 / units);
        if constexpr (LT == TYPE_DATE)
            values[destination + i] = static_cast<DateValue>(timestamp);
        else
            values[destination + i] = timestamp;
    }
    return Status::OK();
}

// HalfFloatArray::Value returns IEEE bits, not a numeric uint16 value.
// Install this at every leaf so list/struct conversion keeps its null handling.
template <LogicalType LT>
Status convert_lance_half(const arrow::Array* array, size_t start, size_t count, Column* column, size_t destination,
                          uint8_t* nulls, Filter*, ArrowConvertContext*, ConvertFuncTree*) {
    const auto* source = static_cast<const arrow::HalfFloatArray*>(array);
    auto& values = static_cast<RunTimeColumnType<LT>*>(column)->get_data();
    values.resize(destination + count);
    for (size_t i = 0; i < count; ++i) {
        values[destination + i] = (nulls != nullptr && nulls[i] != 0) || array->IsNull(start + i)
                                          ? 0
                                          : arrow::util::Float16::FromBits(source->Value(start + i)).ToFloat();
    }
    return Status::OK();
}

Status convert_lance_uint64(const arrow::Array* array, size_t start, size_t count, Column* column, size_t destination,
                            uint8_t* nulls, Filter*, ArrowConvertContext*, ConvertFuncTree*) {
    const auto* source = static_cast<const arrow::UInt64Array*>(array);
    auto& values = static_cast<Decimal128Column*>(column)->get_data();
    values.resize(destination + count);
    for (size_t i = 0; i < count; ++i) {
        values[destination + i] = (nulls != nullptr && nulls[i] != 0) || array->IsNull(start + i)
                                          ? 0
                                          : static_cast<int128_t>(source->Value(start + i));
    }
    return Status::OK();
}

void configure_lance_conversion(const arrow::DataType* source, const TypeDescriptor& target, ConvertFuncTree* plan) {
    if (source->id() == arrow::Type::DICTIONARY) {
        configure_lance_conversion(static_cast<const arrow::DictionaryType*>(source)->value_type().get(), target, plan);
        return;
    }
    if (source->id() == arrow::Type::UINT64 && target.type == TYPE_DECIMAL128) {
        plan->func = convert_lance_uint64;
    } else if (source->id() == arrow::Type::HALF_FLOAT) {
        if (target.type == TYPE_FLOAT)
            plan->func = convert_lance_half<TYPE_FLOAT>;
        else if (target.type == TYPE_DOUBLE)
            plan->func = convert_lance_half<TYPE_DOUBLE>;
    } else if (source->id() == arrow::Type::DATE32 || source->id() == arrow::Type::DATE64 ||
               source->id() == arrow::Type::TIMESTAMP) {
        if (target.type == TYPE_DATE)
            plan->func = convert_lance_temporal<TYPE_DATE>;
        else if (target.type == TYPE_DATETIME)
            plan->func = convert_lance_temporal<TYPE_DATETIME>;
    } else if (target.type == TYPE_ARRAY && plan->children.size() == 1) {
        configure_lance_conversion(source->field(0)->type().get(), target.children[0], plan->children[0].get());
    } else if (target.type == TYPE_STRUCT && source->id() == arrow::Type::STRUCT) {
        const auto* struct_type = static_cast<const arrow::StructType*>(source);
        for (size_t i = 0; i < target.children.size(); ++i) {
            auto field = struct_type->GetFieldByName(target.field_names[i]);
            configure_lance_conversion(field->type().get(), target.children[i], plan->children[i].get());
        }
    }
}

// ImportRecordBatch consumes the C data on success. Also release anything it leaves
// behind on import failure; release callbacks are nulled when ownership transfers.
struct ArrowOutput {
    ArrowArray array{};
    ArrowSchema schema{};
    ~ArrowOutput() {
        if (array.release != nullptr) array.release(&array);
        if (schema.release != nullptr) schema.release(&schema);
    }
};
} // namespace

LanceNativeReader::LanceNativeReader() = default;
LanceNativeReader::~LanceNativeReader() {
    close();
}

Status LanceNativeReader::open(RuntimeState* state, const TupleDescriptor* tuple, const std::string& uri,
                               const TCloudConfiguration& cloud, bool empty_projection) {
    close();
    RETURN_IF_CANCELLED(state);
    _tuple = tuple;
    _mem_tracker = state->instance_mem_tracker_ptr();
    _state = state;
    _max_chunk_size = state->chunk_size();
    _empty_projection = empty_projection;
    if (_tuple->slots().empty()) return Status::NotSupported("Lance scan requires a materialized slot");
    return _open_reader(uri, cloud);
}

std::vector<std::string> LanceNativeReader::projection_columns(const TupleDescriptor* tuple) {
    std::vector<std::string> columns;
    columns.reserve(tuple->slots().size());
    for (const auto* slot : tuple->slots()) {
        // The FE slot type already includes all fields used by projections and residual predicates.
        auto name = path_segment(slot->col_name());
        if (project_struct_fields(*slot)) {
            for (const auto& field : slot->type().field_names) {
                columns.emplace_back(name + "." + path_segment(field));
            }
        } else {
            columns.emplace_back(std::move(name));
        }
    }
    return columns;
}

Status LanceNativeReader::_open_reader(const std::string& dataset_uri, const TCloudConfiguration& cloud) {
    const auto names = _empty_projection ? std::vector<std::string>{} : projection_columns(_tuple);
    if (!_empty_projection && names.empty()) return Status::NotSupported("Lance scan requires a materialized slot");
    std::vector<SrLanceString> fields;
    fields.reserve(names.size());
    for (const auto& name : names) fields.emplace_back(to_lance_string(name));
    // StarRocks cloud properties are normalized into SDK storage options in Rust.
    std::vector<SrLanceStringPair> properties;
    for (const auto& [key, value] : cloud.cloud_properties)
        properties.push_back({to_lance_string(key), to_lance_string(value)});
    char* error = nullptr;
    const auto* table = dynamic_cast<const LanceTableDescriptor*>(_tuple->table_desc());
    const int64_t version = table == nullptr ? 0 : table->lance_dataset_version();
    if (version < 0) return Status::InvalidArgument("Invalid Lance dataset version");
    int result = sr_lance_reader_open(to_lance_string(dataset_uri), version, fields.data(), fields.size(),
                                      _max_chunk_size, cloud.cloud_type, properties.data(), properties.size(),
                                      {is_cancelled, _state}, &_reader, &error);
    if (_state->is_cancelled()) {
        sr_lance_free_error(error);
        return Status::Cancelled("Lance scan cancelled");
    }
    if (result != SR_LANCE_NEXT_BATCH) return lance_error_status(error);
    return Status::OK();
}

Status LanceNativeReader::get_next(RuntimeState* state, ChunkPtr* chunk) {
    if (_reader == nullptr) return Status::InternalError("Lance reader is not open");
    RETURN_IF_CANCELLED(state);
    while (_batch_is_exhausted()) {
        RETURN_IF_ERROR(_next_batch());
    }
    RETURN_IF_CANCELLED(state);
    return _append_batch_to_read_chunk(chunk);
}

bool LanceNativeReader::_batch_is_exhausted() const {
    return _arrow_batch == nullptr || _batch_start_idx >= _arrow_batch->num_rows();
}

Status LanceNativeReader::_next_batch() {
    _release_batch();
    _batch_start_idx = 0;
    while (true) {
        RETURN_IF_CANCELLED(_state);
        ArrowOutput output;
        char* error = nullptr;
        int result;
        {
            SCOPED_RAW_TIMER(&_io_time_ns);
            result = sr_lance_reader_next(_reader, &output.array, &output.schema, &error);
        }
        if (result == SR_LANCE_NEXT_EOF) return Status::EndOfFile("Lance scan completed");
        if (result == SR_LANCE_NEXT_PENDING) continue;
        if (result != SR_LANCE_NEXT_BATCH) return lance_error_status(error);
        auto arrow_batch_result = arrow::ImportRecordBatch(&output.array, &output.schema);
        if (!arrow_batch_result.ok()) return Status::InternalError("Cannot import Lance Arrow batch");
        _arrow_batch = std::move(arrow_batch_result).ValueOrDie();
        const int64_t bytes = arrow::util::TotalBufferSize(*_arrow_batch);
        if (_mem_tracker != nullptr) {
            if (_mem_tracker->try_consume(bytes) != nullptr) {
                _arrow_batch.reset();
                return Status::MemoryLimitExceeded("Lance Arrow batch exceeds query memory limit");
            }
            _batch_bytes = bytes;
        }
        return Status::OK();
    }
}

Status LanceNativeReader::_append_batch_to_read_chunk(ChunkPtr* chunk) {
    const auto remaining_batch = _arrow_batch->num_rows() - _batch_start_idx;
    const auto num_elements = std::min<int64_t>(remaining_batch, _max_chunk_size);
    SCOPED_RAW_TIMER(&_convert_time_ns);
    RETURN_IF_ERROR(convert_batch(_state, _tuple, _arrow_batch->Slice(_batch_start_idx, num_elements), chunk,
                                  _empty_projection));
    _batch_start_idx += num_elements;
    return Status::OK();
}

Status LanceNativeReader::convert_batch(RuntimeState* state, const TupleDescriptor* tuple,
                                        const std::shared_ptr<arrow::RecordBatch>& batch, ChunkPtr* chunk,
                                        bool empty_projection) {
    if (empty_projection) {
        if (batch->num_columns() != 0 || tuple->slots().size() != 1) {
            return Status::InternalError("Invalid Lance empty projection batch or tuple");
        }
        // Chunk derives its row count from its first column. Retain the planner's unused
        // slot as a typed constant, without allocating a default value per row and field.
        const auto* slot = tuple->slots()[0];
        auto column = ColumnHelper::create_column(slot->type(), slot->is_nullable());
        column->append_default();
        auto result = std::make_shared<Chunk>();
        result->append_column(ConstColumn::create(std::move(column), batch->num_rows()), slot->id());
        *chunk = std::move(result);
        return Status::OK();
    }
    auto read_chunk = std::make_shared<Chunk>();
    auto dst = std::make_shared<Chunk>();
    ObjectPool pool;
    Filter chunk_filter(batch->num_rows(), 1);
    ArrowConvertContext conv_ctx;
    conv_ctx.timezone = state->timezone();
    bool conversion_error = false;
    conv_ctx.report_error_message = [&](const std::string&, const std::string&, int64_t) { conversion_error = true; };
    std::vector<Expr*> cast_exprs;
    for (const auto* slot_desc : tuple->slots()) {
        ASSIGN_OR_RETURN(auto array, projected_column(*batch, *slot_desc));
        if (!slot_desc->is_nullable() && array->null_count() != 0) {
            return Status::DataQualityError("Null in non-nullable Lance column: " + std::string(slot_desc->col_name()));
        }
        RETURN_IF_ERROR(validate_lance_type(array->type().get(), slot_desc->type()));
        ASSIGN_OR_RETURN(auto projected_type, project_lance_type(array->type(), slot_desc->type()));
        ConvertFuncTree conv_func;
        Expr* cast_expr = nullptr;
        MutableColumnPtr column;
        RETURN_IF_ERROR(
                create_arrow_column(projected_type.get(), slot_desc, &column, &conv_func, &cast_expr, pool, true));
        configure_lance_conversion(array->type().get(), slot_desc->type(), &conv_func);
        conv_ctx.set_current_column(slot_desc->col_name(), slot_desc->type());
        RETURN_IF_ERROR(convert_arrow_array_to_column(&conv_func, batch->num_rows(), array.get(), column.get(), 0, 0,
                                                      &chunk_filter, &conv_ctx));
        if (conversion_error || std::find(chunk_filter.begin(), chunk_filter.end(), 0) != chunk_filter.end()) {
            return Status::DataQualityError("Invalid value in Lance column: " + std::string(slot_desc->col_name()));
        }
        read_chunk->append_column(std::move(column), slot_desc->id());
        cast_exprs.push_back(cast_expr);
    }
    for (size_t i = 0; i < cast_exprs.size(); ++i) {
        const auto* slot_desc = tuple->slots()[i];
        ASSIGN_OR_RETURN(auto column, cast_exprs[i]->evaluate_checked(nullptr, read_chunk.get()));
        column = ColumnHelper::unfold_const_column(slot_desc->type(), batch->num_rows(), column);
        if (!slot_desc->is_nullable()) {
            if (column->has_null()) {
                return Status::DataQualityError("Null in non-nullable Lance column: " +
                                                std::string(slot_desc->col_name()));
            }
            if (column->is_nullable()) {
                column = down_cast<const NullableColumn*>(column.get())->data_column();
            }
        }
        dst->append_column(std::move(column), slot_desc->id());
    }
    *chunk = std::move(dst);
    return Status::OK();
}

void LanceNativeReader::_release_batch() {
    _arrow_batch.reset();
    if (_batch_bytes != 0) {
        _mem_tracker->release(_batch_bytes);
        _batch_bytes = 0;
    }
}

void LanceNativeReader::close() {
    _release_batch();
    _batch_start_idx = 0;
    if (_reader != nullptr) {
        sr_lance_reader_close(_reader);
        _reader = nullptr;
    }
}
} // namespace starrocks
