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

#include "exprs/udf/udf_call_stub.h"

#include <arrow/memory_pool.h>
#include <arrow/util/byte_size.h>
#include <fmt/format.h>

#include <memory>
#include <string>
#include <utility>

#include "base/utility/arrow_utils.h"
#include "column/arrow/arrow_to_starrocks_converter.h"
#include "column/arrow/record_batch_converter.h"
#include "column/arrow/type_to_arrow_converter.h"
#include "column/nullable_column.h"
#include "common/compiler_util.h"
#include "common/status.h"
#include "exprs/function_helper.h"
#include "gutil/casts.h"

namespace starrocks {

struct SchemaNameGenerator {
    size_t id = 0;
    std::string generate() { return std::to_string(id); }
};

// Recursively build a ConvertFuncTree mirroring the Arrow result type.
// The Arrow schema returned by the Python worker is constructed from the same
// StarRocks return type via convert_to_arrow_type, so nested shapes match by
// construction — but we still validate for safety.
static Status build_arrow_to_sr_convert_tree(const arrow::DataType& arrow_type, const TypeDescriptor& sr_type,
                                             bool is_nullable, ConvertFuncTree* tree) {
    auto at = arrow_type.id();
    auto lt = sr_type.type;
    tree->func = get_arrow_converter(at, lt, is_nullable, /*is_strict=*/true);
    if (tree->func == nullptr) {
        return Status::NotSupported(fmt::format("unsupported arrow type {} to starrocks type {}", arrow_type.ToString(),
                                                type_to_string(lt)));
    }
    tree->children.clear();
    tree->field_names.clear();

    switch (lt) {
    case TYPE_ARRAY: {
        if (at != ArrowTypeId::LIST && at != ArrowTypeId::LARGE_LIST && at != ArrowTypeId::FIXED_SIZE_LIST) {
            return Status::InternalError(
                    fmt::format("Arrow type {} does not match StarRocks ARRAY", arrow_type.ToString()));
        }
        auto child = std::make_unique<ConvertFuncTree>();
        const auto& element_arrow_type = *arrow_type.field(0)->type();
        RETURN_IF_ERROR(build_arrow_to_sr_convert_tree(element_arrow_type, sr_type.children[0],
                                                       /*is_nullable=*/true, child.get()));
        tree->children.emplace_back(std::move(child));
        break;
    }
    case TYPE_MAP: {
        if (at != ArrowTypeId::MAP) {
            return Status::InternalError(
                    fmt::format("Arrow type {} does not match StarRocks MAP", arrow_type.ToString()));
        }
        const auto* map_type = down_cast<const arrow::MapType*>(&arrow_type);
        const arrow::DataType* sub_types[2] = {map_type->key_type().get(), map_type->item_type().get()};
        for (int i = 0; i < 2; ++i) {
            auto child = std::make_unique<ConvertFuncTree>();
            RETURN_IF_ERROR(build_arrow_to_sr_convert_tree(*sub_types[i], sr_type.children[i],
                                                           /*is_nullable=*/true, child.get()));
            tree->children.emplace_back(std::move(child));
        }
        break;
    }
    case TYPE_STRUCT: {
        if (at != ArrowTypeId::STRUCT) {
            return Status::InternalError(
                    fmt::format("Arrow type {} does not match StarRocks STRUCT", arrow_type.ToString()));
        }
        tree->field_names = sr_type.field_names;
        for (size_t i = 0; i < sr_type.children.size(); ++i) {
            auto child = std::make_unique<ConvertFuncTree>();
            // Arrow field order may not match StarRocks struct field order — look up by name.
            int idx = -1;
            for (int j = 0; j < arrow_type.num_fields(); ++j) {
                if (arrow_type.field(j)->name() == sr_type.field_names[i]) {
                    idx = j;
                    break;
                }
            }
            if (idx >= 0) {
                const auto& child_arrow_type = *arrow_type.field(idx)->type();
                RETURN_IF_ERROR(build_arrow_to_sr_convert_tree(child_arrow_type, sr_type.children[i],
                                                               /*is_nullable=*/true, child.get()));
            }
            // If the field is missing, leave the child tree empty — the StructGuard converter
            // appends nulls for that column.
            tree->children.emplace_back(std::move(child));
        }
        break;
    }
    default:
        break;
    }
    return Status::OK();
}

StatusOr<ColumnPtr> AbstractArrowFuncCallStub::evaluate(const Columns& columns, size_t row_num) {
    RETURN_IF_DCHECK_EQ_FAILED(_arg_types.size(), columns.size());
    ASSIGN_OR_RETURN(auto batch, _convert_to_arrow(columns, row_num));

    auto result = FunctionHelper::create_column(_return_type, true);
    result->reserve(row_num);
    size_t start = 0;
    do {
        // A call that cannot take the whole batch takes a slice of its rows, which shares the batch's buffers.
        ASSIGN_OR_RETURN(const size_t size, _rows_of_next_call(*batch, start));
        ASSIGN_OR_RETURN(auto output,
                         do_evaluate(size == row_num ? std::move(*batch) : std::move(*batch->Slice(start, size))));
        RETURN_IF_ERROR(_append_result(*output, size, result.get()));
        start += size;
    } while (start < row_num);
    return result;
}

StatusOr<size_t> AbstractArrowFuncCallStub::_rows_of_next_call(const RecordBatch& batch, size_t start) const {
    const size_t limit = max_batch_bytes();
    size_t size = batch.num_rows() - start;
    if (limit == 0) {
        return size;
    }
    while (size > 1) {
        // The bytes of the buffers that the slice refers to, as they are passed.
        auto bytes = arrow::util::ReferencedBufferSize(*batch.Slice(start, size));
        if (!bytes.ok()) {
            return to_status(bytes.status());
        }
        if (static_cast<size_t>(*bytes) <= limit) {
            break;
        }
        size = (size + 1) / 2;
    }
    return size;
}

StatusOr<std::shared_ptr<arrow::RecordBatch>> AbstractArrowFuncCallStub::_convert_to_arrow(const Columns& columns,
                                                                                           size_t row_num) const {
    SchemaNameGenerator name_generator;
    arrow::SchemaBuilder schema_builder;
    for (size_t i = 0; i < columns.size(); ++i) {
        std::shared_ptr<arrow::Field> field;
        RETURN_IF_ERROR(
                convert_to_arrow_field(_arg_types[i], name_generator.generate(), columns[i]->is_nullable(), &field));
        RETURN_IF_ERROR(to_status(schema_builder.AddField(field)));
    }
    std::shared_ptr<arrow::Schema> schema;
    RETURN_IF_ERROR(to_status(schema_builder.Finish().Value(&schema)));

    std::shared_ptr<arrow::RecordBatch> batch;
    RETURN_IF_ERROR(convert_columns_to_arrow_batch(row_num, columns, arrow::default_memory_pool(), _arg_types.data(),
                                                   schema, &batch));
    return batch;
}

Status AbstractArrowFuncCallStub::_append_result(const RecordBatch& output, size_t num_rows, Column* result) const {
    if (output.num_columns() != 1) {
        return Status::InternalError(fmt::format("Invalid result batch expect 1 but found {}", output.num_columns()));
    }
    if (output.num_rows() != num_rows) {
        return Status::InternalError(
                fmt::format("Invalid result batch expect {} rows but found {}", num_rows, output.num_rows()));
    }
    const arrowArray& array = *output.column(0);
    const arrowField& field = *output.schema()->field(0);

    // Build a recursive converter tree so that ARRAY / MAP / STRUCT (and arbitrarily
    // nested combinations) dispatch into the correct child converters.
    ConvertFuncTree tree;
    RETURN_IF_ERROR(build_arrow_to_sr_convert_tree(*field.type(), _return_type, field.nullable(), &tree));

    // UDF return result is always nullable. The rows are appended at `start`.
    auto* nullable_column = down_cast<NullableColumn*>(result);
    auto* null_column = nullable_column->null_column_raw_ptr();
    const size_t start = result->size();
    if (fill_null_column(&array, 0, num_rows, null_column, start) != 0) {
        nullable_column->set_has_null(true);
    }
    // Only now: fill_null_column sized the null column, which may have moved its data.
    uint8_t* null_data = null_column->get_data().data() + start;

    // A converter clears the filter of a row whose value the result column cannot hold, such as a string longer
    // than the longest VARCHAR, and appends a default value for it; such a row is NULL below. Converters index the
    // filter by row of the result column.
    Filter filter(start + num_rows, 1);
    // Pass nullptr ctx to match the legacy primitive path. Some primitive
    // converters (e.g. the BINARY/STRING specialization) check `ctx != nullptr`
    // but then unconditionally deref `ctx->current_slot`, so a stub context
    // with a null slot would crash. UDF flow has no SlotDescriptor and never
    // hits the timestamp / non-nullable branches that need a real ctx.
    RETURN_IF_ERROR(tree.func(&array, 0, num_rows, nullable_column->data_column_raw_ptr(), start, null_data, &filter,
                              nullptr, &tree));
    for (size_t i = 0; i < num_rows; ++i) {
        if (filter[start + i] == 0) {
            null_data[i] = DATUM_NULL;
        }
    }
    nullable_column->update_has_null();
    return Status::OK();
}

class ErrorArrowFuncCallStub : public UDFCallStub {
public:
    ErrorArrowFuncCallStub(Status error_status) : _status(std::move(error_status)) {}
    StatusOr<ColumnPtr> evaluate(const Columns& columns, size_t row_num) override { return _status; }

private:
    Status _status;
};

std::unique_ptr<UDFCallStub> create_error_call_stub(Status error_status) {
    DCHECK(!error_status.ok());
    return std::make_unique<ErrorArrowFuncCallStub>(std::move(error_status));
}

StatusOr<ColumnPtr> UDFCallStubPool::evaluate(const StubBuilder& build, const Columns& columns, size_t row_num) {
    std::unique_ptr<UDFCallStub> stub;
    {
        std::lock_guard<std::mutex> guard(_lock);
        if (!_idle.empty()) {
            stub = std::move(_idle.back());
            _idle.pop_back();
        }
    }
    if (stub == nullptr) {
        // Build outside the lock: building may start a worker process and connect to it.
        stub = build();
        DCHECK(stub != nullptr);
        std::lock_guard<std::mutex> guard(_lock);
        ++_num_built;
    }

    auto result = stub->evaluate(columns, row_num);
    if (result.ok()) {
        std::lock_guard<std::mutex> guard(_lock);
        _idle.emplace_back(std::move(stub));
    }
    // A failed call may leave its stream with an unread reply, so the stub is dropped, not reused.
    return result;
}

size_t UDFCallStubPool::num_built() const {
    std::lock_guard<std::mutex> guard(_lock);
    return _num_built;
}

StatusOr<ColumnPtr> DriverUDFCallStubPools::evaluate(int32_t driver_id, const StubBuilder& build,
                                                     const Columns& columns, size_t row_num) {
    UDFCallStubPool* pool = nullptr;
    {
        std::lock_guard<std::mutex> guard(_lock);
        auto& slot = _pools[driver_id];
        if (slot == nullptr) {
            slot = std::make_unique<UDFCallStubPool>();
        }
        pool = slot.get();
    }
    return pool->evaluate([&]() { return build(driver_id); }, columns, row_num);
}

const UDFCallStubPool* DriverUDFCallStubPools::pool(int32_t driver_id) const {
    std::lock_guard<std::mutex> guard(_lock);
    auto it = _pools.find(driver_id);
    return it == _pools.end() ? nullptr : it->second.get();
}

size_t UDFCallStubPool::num_idle() const {
    std::lock_guard<std::mutex> guard(_lock);
    return _idle.size();
}

} // namespace starrocks
