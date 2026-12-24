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

#include "exprs/json_functions.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <vector>

#include "column/chunk.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/flat_json/flat_json_internal.h"
#include "column/json_column.h"
#include "column/json_converter.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "common/compiler_util.h"
#include "common/config_json_flat_fwd.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/cast_expr.h"
#include "exprs/column_ref.h"
#include "exprs/function_context.h"
#include "exprs/function_helper.h"
#include "exprs/hyper_json_transformer.h"
#include "exprs/jsonpath.h"
#include "glog/logging.h"
#include "gutil/casts.h"
#include "gutil/strings/substitute.h"
#include "simdjson.h"
#include "types/json_value.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"
#include "velocypack/Builder.h"
#include "velocypack/Iterator.h"

namespace starrocks {

// Forward declaration for helper function
static bool json_slice_contains(const arangodb::velocypack::Slice& target,
                                const arangodb::velocypack::Slice& candidate);

StatusOr<ColumnPtr> JsonFunctions::get_json_int(FunctionContext* context, const Columns& columns) {
    return _get_json_value<TYPE_INT>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_json_bigint(FunctionContext* context, const Columns& columns) {
    return _get_json_value<TYPE_BIGINT>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_json_double(FunctionContext* context, const Columns& columns) {
    return _get_json_value<TYPE_DOUBLE>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_json_string(FunctionContext* context, const Columns& columns) {
    return _get_json_value<TYPE_VARCHAR>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_json_scalar_string(FunctionContext* context, const Columns& columns) {
    return _get_json_scalar_value(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_native_json_bool(FunctionContext* context, const Columns& columns) {
    return _json_query_impl<TYPE_BOOLEAN>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_native_json_int(FunctionContext* context, const Columns& columns) {
    return _json_query_impl<TYPE_INT>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_native_json_bigint(FunctionContext* context, const Columns& columns) {
    return _json_query_impl<TYPE_BIGINT>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_native_json_double(FunctionContext* context, const Columns& columns) {
    return _json_query_impl<TYPE_DOUBLE>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_native_json_string(FunctionContext* context, const Columns& columns) {
    return _json_query_impl<TYPE_VARCHAR>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::get_native_json_scalar_string(FunctionContext* context, const Columns& columns) {
    return _json_query_scalar_impl(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::parse_json(FunctionContext* context, const Columns& columns) {
    int num_rows = columns[0]->size();
    ColumnViewer<TYPE_VARCHAR> viewer(columns[0]);
    ColumnBuilder<TYPE_JSON> result(num_rows);

    for (int row = 0; row < columns[0]->size(); row++) {
        if (viewer.is_null(row)) {
            result.append_null();
            continue;
        }
        auto slice = viewer.value(row);

        auto json = JsonValue::parse(slice);
        if (!json.ok()) {
            if (context != nullptr && context->allow_throw_exception()) {
                return json.status();
            }
            result.append_null();
        } else {
            result.append(std::move(json.value()));
        }
    }

    DCHECK(num_rows == result.data_column_raw_ptr()->size());
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_string(FunctionContext* context, const Columns& columns) {
    ColumnViewer<TYPE_JSON> viewer(columns[0]);
    ColumnBuilder<TYPE_VARCHAR> result(columns[0]->size());

    for (int row = 0; row < columns[0]->size(); row++) {
        if (viewer.is_null(row)) {
            result.append_null();
        } else {
            JsonValue* json = viewer.value(row);
            auto json_str = json->to_string();
            if (!json_str.ok()) {
                result.append_null();
            } else {
                result.append(json_str.value());
            }
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_pretty(FunctionContext* context, const Columns& columns) {
    ColumnViewer<TYPE_JSON> viewer(columns[0]);
    ColumnBuilder<TYPE_VARCHAR> result(columns[0]->size());

    arangodb::velocypack::Options options = arangodb::velocypack::Options::Defaults;
    options.prettyPrint = true;

    for (int row = 0; row < columns[0]->size(); row++) {
        if (viewer.is_null(row)) {
            result.append_null();
        } else {
            JsonValue* json = viewer.value(row);

            // LCOV_EXCL_START
            try {
                std::string pretty_json = json->to_vslice().toJson(&options);
                result.append(pretty_json);
            } catch (const std::exception& e) {
                result.append_null();
            }
            // LCOV_EXCL_STOP
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> _string_json(FunctionContext* context, const Columns& columns) {
    ColumnViewer<TYPE_VARCHAR> viewer(columns[0]);
    ColumnBuilder<TYPE_JSON> result(columns[0]->size());

    for (int row = 0; row < columns[0]->size(); row++) {
        if (viewer.is_null(row)) {
            result.append_null();
        } else {
            auto raw = viewer.value(row);
            JsonValue json_value;
            auto st = JsonValue::parse(raw, &json_value);
            if (!st.ok()) {
                if (context != nullptr && context->allow_throw_exception()) {
                    return st;
                }
                result.append_null();
            } else {
                result.append(std::move(json_value));
            }
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

template <LogicalType ResultType>
static StatusOr<ColumnPtr> get_json_value_by_keys(FunctionContext* context, const Columns& columns);

template <LogicalType ResultType>
StatusOr<ColumnPtr> JsonFunctions::_get_json_value(FunctionContext* context, const Columns& columns) {
    if constexpr (ResultType == TYPE_VARCHAR || ResultType == TYPE_INT || ResultType == TYPE_BIGINT) {
        ASSIGN_OR_RETURN(auto by_keys, get_json_value_by_keys<ResultType>(context, columns));
        if (by_keys != nullptr) {
            return by_keys;
        }
    }
    ASSIGN_OR_RETURN(auto jsons, _string_json(context, columns));
    const auto& paths = columns[1];
    return _full_json_query_impl<ResultType>(context, Columns{jsons, paths});
}

StatusOr<ColumnPtr> JsonFunctions::_get_json_scalar_value(FunctionContext* context, const Columns& columns) {
    ASSIGN_OR_RETURN(auto jsons, _string_json(context, columns));
    const auto& paths = columns[1];
    return _full_json_query_impl<TYPE_VARCHAR>(context, Columns{jsons, paths}, true);
}

//////////////////////////// User visiable functions /////////////////////////////////
struct NativeJsonState {
public:
    JsonPath json_path;

    // flat json used
    std::once_flag init_flat_once;
    bool init_flat = false;
    bool is_partial_match = false;
    LogicalType flat_column_type;
    std::string flat_path;
    JsonPath real_path;

    // support cast expr
    ObjectPool pool;
    Expr* ref;
    Expr* cast_expr;

    bool is_json_column_scalar = false;
};

static NativeJsonState* get_native_json_state(FunctionContext* context) {
    return reinterpret_cast<NativeJsonState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
}

// A constant path of object keys only, such as $.a.b, or nullptr.
static const JsonPath* prepared_key_path(FunctionContext* context) {
    const auto* state = get_native_json_state(context);
    if (state == nullptr || state->json_path.paths.size() < 2) {
        return nullptr;
    }
    const auto& pieces = state->json_path.paths;
    for (size_t i = 1; i < pieces.size(); ++i) {
        if (pieces[i].key.empty() || pieces[i].key == "$" ||
            pieces[i].array_selector->type != ArraySelectorType::NONE) {
            return nullptr;
        }
    }
    return &state->json_path;
}

// get_json_string/int on JSON text with a constant path of object keys: simdjson parses and validates each row and
// the keys are looked up in its DOM, without building the velocypack value that the general path queries. simdjson
// accepts no more than velocypack does (it also rejects invalid UTF-8 and integers beyond 64 bits, and its depth
// limit is velocypack's), so a row takes the general path whenever the two might give different results: simdjson
// rejects the text, a key on the path is not unique in its object (velocypack's lookup does not take the first of
// duplicates), or the value is a double (velocypack parses some differently), an array or an object.
// Returns nullptr when the path is not such a path.
template <LogicalType ResultType>
static StatusOr<ColumnPtr> get_json_value_by_keys(FunctionContext* context, const Columns& columns) {
    const JsonPath* path = prepared_key_path(context);
    if (path == nullptr) {
        return nullptr;
    }
    using CppType = RunTimeCppType<ResultType>;
    ColumnViewer<TYPE_VARCHAR> viewer(columns[0]);
    const size_t num_rows = columns[0]->size();
    ColumnBuilder<ResultType> result(num_rows);

    simdjson::dom::parser parser;
    if (parser.allocate(4096, JsonValue::max_nesting_depth()) != simdjson::SUCCESS) {
        return Status::MemoryAllocFailed("allocate json parser");
    }
    std::string padded;
    vpack::Builder builder;
    // The general path for one row, as _string_json and _full_json_query_impl run it.
    auto query_general = [&](const Slice& text) -> Status {
        auto json = JsonValue::parse_json_or_string(text);
        if (!json.ok()) {
            if (context->allow_throw_exception()) {
                return json.status();
            }
            result.append_null();
            return Status::OK();
        }
        builder.clear();
        vpack::Slice slice = JsonPath::extract(&json.value(), *path, &builder);
        if (!cast_vpjson_to<ResultType, false>(slice, result).ok()) {
            result.append_null();
        }
        return Status::OK();
    };

    // Looks the path up in |text| and appends the result, or returns false, having appended nothing, when the row
    // must take the general path.
    auto lookup = [&](const Slice& text) -> bool {
        if (padded.size() < text.size + simdjson::SIMDJSON_PADDING) {
            padded.resize(text.size + simdjson::SIMDJSON_PADDING);
        }
        memcpy(padded.data(), text.data, text.size);
        simdjson::dom::element value;
        if (parser.parse(padded.data(), text.size, false).get(value) != simdjson::SUCCESS) {
            return false;
        }
        for (size_t i = 1; i < path->paths.size(); ++i) {
            simdjson::dom::object object;
            if (value.get_object().get(object) != simdjson::SUCCESS) {
                result.append_null();
                return true;
            }
            const std::string& key = path->paths[i].key;
            size_t matches = 0;
            for (auto field : object) {
                if (field.key == key && matches++ == 0) {
                    value = field.value;
                }
            }
            if (matches == 0) {
                result.append_null();
                return true;
            }
            if (matches > 1) {
                return false;
            }
        }
        switch (value.type()) {
        case simdjson::dom::element_type::NULL_VALUE:
            result.append_null();
            return true;
        case simdjson::dom::element_type::BOOL:
            if constexpr (ResultType == TYPE_VARCHAR) {
                result.append(value.get_bool().value_unsafe() ? Slice("true") : Slice("false"));
            } else {
                result.append(value.get_bool().value_unsafe());
            }
            return true;
        case simdjson::dom::element_type::STRING:
            if constexpr (ResultType == TYPE_VARCHAR) {
                std::string_view str = value.get_string().value_unsafe();
                result.append(Slice(str.data(), str.size()));
                return true;
            }
            return false;
        case simdjson::dom::element_type::INT64: {
            const int64_t v = value.get_int64().value_unsafe();
            if constexpr (ResultType == TYPE_VARCHAR) {
                auto f = fmt::format_int(v);
                result.append(Slice(f.data(), f.size()));
                return true;
            } else {
                if (v < std::numeric_limits<CppType>::min() || v > std::numeric_limits<CppType>::max()) {
                    return false;
                }
                result.append(static_cast<CppType>(v));
                return true;
            }
        }
        case simdjson::dom::element_type::UINT64:
            if constexpr (ResultType == TYPE_VARCHAR) {
                auto f = fmt::format_int(value.get_uint64().value_unsafe());
                result.append(Slice(f.data(), f.size()));
                return true;
            }
            return false;
        default:
            return false;
        }
    };

    // When most rows reach values left to the general path (doubles, arrays, objects), parsing each row twice costs
    // more than the lookup saves: when most of the first rows of a block take the general path, the rest of the
    // block takes it directly.
    constexpr size_t kBlockRows = 256;
    constexpr size_t kSampleRows = 32;
    size_t sampled_general = 0;
    bool general_block = false;
    for (size_t row = 0; row < num_rows; ++row) {
        if (row % kBlockRows == 0) {
            sampled_general = 0;
            general_block = false;
        }
        if (viewer.is_null(row)) {
            result.append_null();
            continue;
        }
        const Slice text = viewer.value(row);
        if (!general_block && text.size <= kJSONLengthLimit) {
            if (lookup(text)) {
                continue;
            }
            if (row % kBlockRows < kSampleRows && ++sampled_general > kSampleRows / 2) {
                general_block = true;
            }
        }
        RETURN_IF_ERROR(query_general(text));
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

static StatusOr<JsonPath*> get_prepared_or_parse(FunctionContext* context, Slice slice, JsonPath* out) {
    auto* prepared = reinterpret_cast<NativeJsonState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    if (prepared != nullptr && !prepared->json_path.is_empty()) {
        return &prepared->json_path;
    }
    auto res = JsonPath::parse(slice);
    RETURN_IF(!res.ok(), res.status());
    out->reset(std::move(res.value()));
    return out;
}

Status JsonFunctions::native_json_path_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    if (context->is_notnull_constant_column(1)) {
        auto path_column = context->get_constant_column(1);
        Slice path_value = ColumnHelper::get_const_value<TYPE_VARCHAR>(path_column);
        auto json_path = JsonPath::parse(path_value);
        RETURN_IF(!json_path.ok(), json_path.status());

        auto* state = new NativeJsonState();
        state->json_path.reset(std::move(json_path.value()));
        state->init_flat = false;
        context->set_function_state(scope, state);
        VLOG(10) << "prepare json path: " << path_value;
    } else {
        auto* state = new NativeJsonState();
        state->init_flat = false;
        context->set_function_state(scope, state);
    }
    return Status::OK();
}

Status JsonFunctions::native_json_path_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<NativeJsonState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

StatusOr<ColumnPtr> JsonFunctions::json_query(FunctionContext* context, const Columns& columns) {
    return _json_query_impl<TYPE_JSON>(context, columns);
}

template <LogicalType ResultType>
StatusOr<ColumnPtr> JsonFunctions::_json_query_impl(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    const auto* cc = ColumnHelper::get_data_column(columns[0].get());
    const JsonColumn* js = down_cast<const JsonColumn*>(cc);
    if (js->is_flat_json()) {
        return _flat_json_query_impl<ResultType>(context, columns);
    }
    return _full_json_query_impl<ResultType>(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::_json_query_scalar_impl(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    const auto* cc = ColumnHelper::get_data_column(columns[0].get());
    const JsonColumn* js = down_cast<const JsonColumn*>(cc);
    if (js->is_flat_json()) {
        return _flat_json_query_impl<TYPE_VARCHAR>(context, columns, true);
    }
    return _full_json_query_impl<TYPE_VARCHAR>(context, columns, true);
}

template <LogicalType TargetType>
static StatusOr<ColumnPtr> _extract_with_cast(FunctionContext* context, NativeJsonState* state, const std::string& path,
                                              const JsonColumn* json_column) {
    if (state->init_flat) {
        DCHECK_EQ(json_column->get_flat_field_type(state->flat_path), state->flat_column_type);
        if (state->is_partial_match) {
            DCHECK_EQ(state->flat_column_type, TYPE_JSON);
        }
        return json_column->get_flat_field(state->flat_path);
    }

    // flat json path must be constant
    JsonPath required_path;
    JsonPath* required_path_ptr = &required_path;
    ASSIGN_OR_RETURN(required_path_ptr, get_prepared_or_parse(context, path, required_path_ptr));

    JsonPath real_path;
    for (const auto& flat_path : json_column->flat_column_paths()) {
        ASSIGN_OR_RETURN(auto flat_json_path, JsonPath::parse(flat_path));
        // flat path's depth must less than required_path
        if (required_path_ptr->starts_with(&flat_json_path)) {
            RETURN_IF_ERROR(required_path_ptr->relativize(&flat_json_path, &real_path));

            std::call_once(state->init_flat_once, [&] {
                state->is_partial_match = !real_path.paths.empty();
                state->flat_column_type = json_column->get_flat_field_type(flat_path);
                state->flat_path = flat_path;
                state->real_path.reset(real_path);
                // In the json_flattener.cpp we know that the object and array will become TYPE_JSON
                state->is_json_column_scalar = state->flat_column_type != TYPE_JSON;
                if (TargetType != TYPE_UNKNOWN && real_path.paths.empty() && state->flat_column_type != TargetType) {
                    // full match, check target type is match flat type, need cast again
                    state->ref = state->pool.add(new ColumnRef(TypeDescriptor(state->flat_column_type), 0));
                    state->cast_expr =
                            VectorizedCastExprFactory::from_type(TypeDescriptor(state->flat_column_type),
                                                                 TypeDescriptor(TargetType), state->ref, &state->pool);
                }
                state->init_flat = true;
            });

            return json_column->get_flat_field(flat_path);
        }
    }
    // not found, only should hit here in ut test
    return Status::JsonFormatError(fmt::format("flat json not found json path: {}", path));
}

template <LogicalType TargetType>
static StatusOr<ColumnPtr> _extract_with_hyper(NativeJsonState* state, const std::string& path,
                                               const JsonColumn* json_column) {
    if (!state->init_flat) {
        ASSIGN_OR_RETURN(auto flat_json_path, JsonPath::parse(path));
        std::call_once(state->init_flat_once, [&] {
            std::string flat_path = "";
            bool in_flat = true;
            for (size_t k = 0; k < flat_json_path.paths.size(); k++) {
                auto& p = flat_json_path.paths[k];
                if (p.key == "$" && p.array_selector->type == NONE) {
                    state->real_path.paths.emplace_back(p);
                    continue;
                }
                // A key containing the '.' separator is still a valid flat level once wrapped in
                // quotes (the inverse of JsonFlatPath::split_path, matching SubfieldAccessPathNormalizer
                // on the FE); only a key whose name itself contains a '"' is unrepresentable and falls
                // back to extraction from the reconstructed JSON via real_path.
                if (in_flat && p.key.find('"') == std::string::npos) {
                    flat_path += (p.key.find('.') == std::string::npos) ? "." + p.key : ".\"" + p.key + "\"";
                    if (p.array_selector->type != NONE) {
                        state->real_path.paths.emplace_back("", p.array_selector);
                        in_flat = false;
                    }
                    continue;
                }
                in_flat = false;
                state->real_path.paths.emplace_back(p);
            }

            if (in_flat) {
                state->is_partial_match = false;
                state->flat_column_type = TargetType;
            } else {
                state->is_partial_match = true;
                state->flat_column_type = TYPE_JSON;
            }
            // Remove leading dot if flat_path is not empty
            // flat_path starts with "." when paths are added, but can be empty if no paths were added
            state->flat_path = flat_path.empty() ? "" : flat_path.substr(1);
            if (in_flat) {
                const auto& paths = json_column->flat_column_paths();
                for (size_t i = 0; i < paths.size(); i++) {
                    if (paths[i] == state->flat_path) {
                        state->is_json_column_scalar = json_column->get_flat_field_type(paths[i]) != TYPE_JSON;
                    }
                }
            }
            state->init_flat = true;
        });
    }
    std::vector<std::string> dst_path{state->flat_path};
    LogicalType dtype = state->flat_column_type;
    if constexpr (TargetType == TYPE_UNKNOWN) {
        if (dtype == TYPE_UNKNOWN) {
            dtype = TYPE_JSON;
            const auto& paths = json_column->flat_column_paths();
            for (size_t i = 0; i < paths.size(); i++) {
                if (paths[i] == state->flat_path) {
                    dtype = json_column->get_flat_field_type(paths[i]);
                    break;
                }
            }
        }
    }
    std::vector<LogicalType> dst_type{dtype};
    HyperJsonTransformer transform(dst_path, dst_type, false);
    transform.init_read_task(json_column->flat_column_paths(), json_column->flat_column_types(),
                             json_column->has_remain());

    RETURN_IF_ERROR(transform.trans(json_column->get_flat_fields()));
    auto res = transform.mutable_result();
    DCHECK_EQ(1, res.size());
    res[0]->check_or_die();
    return res[0];
}

template <LogicalType TargetType>
static StatusOr<ColumnPtr> _extract_from_flat_json(FunctionContext* context, const Columns& columns) {
    if (UNLIKELY(columns[0]->is_constant())) {
        return Status::JsonFormatError("flat json doesn't support constant json");
    }

    auto* state = get_native_json_state(context);
    if (UNLIKELY(state == nullptr)) {
        // ut test may be hit here, the json path is invaild
        return Status::JsonFormatError("flat json required prepare status");
    }

    const JsonColumn* json_column;
    if (columns[0]->is_nullable()) {
        auto* nullable = down_cast<const NullableColumn*>(columns[0].get());
        json_column = down_cast<const JsonColumn*>(nullable->data_column().get());
    } else {
        json_column = down_cast<const JsonColumn*>(columns[0].get());
    }

    // flat json path must be constant
    std::string path;
    if (!state->init_flat) {
        if (columns[1]->only_null()) {
            // only null path, return null
            return ColumnHelper::create_const_null_column(columns[0]->size());
        } else if (LIKELY(columns[1]->is_constant())) {
            path = ColumnHelper::get_const_value<TYPE_VARCHAR>(columns[1].get()).to_string();
        } else {
            // just for compatible
            ColumnViewer<TYPE_VARCHAR> viewer(columns[1]);
            if (viewer.is_null(0) || (columns[1]->size() > 1 && viewer.is_null(1))) {
                return Status::JsonFormatError("flat json doesn't support null json path");
            }
            path = viewer.value(0).to_string();
            if (columns[1]->size() > 1 && path != viewer.value(1).to_string()) {
                return Status::JsonFormatError("flat json doesn't support variables json path");
            }
        }
    } else {
        path = state->flat_path;
    }

    if (config::enable_lazy_dynamic_flat_json) {
        ASSIGN_OR_RETURN(auto result, _extract_with_hyper<TargetType>(state, path, json_column));
        // Only a JSON root is rebuilt by merging; a scalar root is never built and stays NULL.
        constexpr bool rebuilds_json_root = TargetType == TYPE_JSON || TargetType == TYPE_UNKNOWN;
        if (rebuilds_json_root && state->flat_path.empty() && result->is_nullable()) {
            // The root is the document itself, NULL exactly where the input row is. The merger marks an object
            // with no flat values NULL, but here it is a document that none of the read paths occur in.
            const auto& data = down_cast<const NullableColumn*>(result.get())->data_column();
            if (columns[0]->is_nullable()) {
                // a copy: the input column belongs to the chunk, and the result may be mutated in place
                return NullableColumn::create(
                        data, down_cast<const NullableColumn*>(columns[0].get())->null_column()->clone());
            }
            return NullableColumn::create(data, NullColumn::create(data->size(), 0));
        }
        return result;
    } else {
        return _extract_with_cast<TargetType>(context, state, path, json_column);
    }
}

template <LogicalType ResultType>
StatusOr<ColumnPtr> JsonFunctions::_flat_json_query_impl(FunctionContext* context, const Columns& columns,
                                                         bool scalar_type_only) {
    ASSIGN_OR_RETURN(auto flat_column, _extract_from_flat_json<ResultType>(context, columns));
    auto* state = get_native_json_state(context);
    if (state->is_partial_match) {
        // partial match, must be json type
        auto num_rows = flat_column->size();
        auto json_viewer = ColumnViewer<TYPE_JSON>(flat_column);
        ColumnBuilder<ResultType> result(num_rows);

        JsonPath stored_path;
        vpack::Builder builder;
        for (int row = 0; row < num_rows; ++row) {
            if (json_viewer.is_null(row)) {
                result.append_null();
                continue;
            }
            JsonValue* json_value = json_viewer.value(row);
            builder.clear();
            vpack::Slice slice = JsonPath::extract(json_value, state->real_path, &builder);
            if (scalar_type_only && !is_slice_scalar_type(slice)) {
                result.append_null();
            } else {
                Status st = cast_vpjson_to<ResultType, false>(slice, result);
                if (!st.ok()) {
                    result.append_null();
                    continue;
                }
            }
        }
        return result.build(ColumnHelper::is_all_const(columns));

    } else {
        // full match
        StatusOr<ColumnPtr> ret;
        if (scalar_type_only && !state->is_json_column_scalar) {
            auto num_rows = flat_column->size();
            ColumnBuilder<ResultType> result(num_rows);
            result.append_nulls(num_rows);
            return result.build(ColumnHelper::is_all_const(columns));
        }
        if (ResultType == TYPE_JSON && ResultType != state->flat_column_type &&
            flat_json::JSON_MERGE_FUNC.contains(state->flat_column_type)) {
            // The flat sub-column holds JSON values of its type (a VARCHAR one holds JSON strings). Rebuild
            // them as JSON instead of casting: a cast parses a string that reads like JSON text.
            ret = flat_json::flat_column_to_json(flat_column, state->flat_column_type);
        } else if (ResultType != state->flat_column_type) {
            DCHECK(state->cast_expr != nullptr);
            Chunk chunk;
            chunk.append_column(flat_column, 0);
            ret = state->cast_expr->evaluate_checked(nullptr, &chunk);
        } else {
            ret = std::move(*flat_column).mutate();
        }
        if (ret.ok()) {
            ret.value()->check_or_die();
            return Column::mutate(std::move(ret.value()));
        } else {
            return ret;
        }
    }
}

template <LogicalType ResultType>
StatusOr<ColumnPtr> JsonFunctions::_full_json_query_impl(FunctionContext* context, const Columns& columns,
                                                         bool scalar_type_only) {
    auto num_rows = columns[0]->size();
    auto json_viewer = ColumnViewer<TYPE_JSON>(columns[0]);
    auto path_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    ColumnBuilder<ResultType> result(num_rows);

    JsonPath stored_path;
    vpack::Builder builder;
    for (int row = 0; row < num_rows; ++row) {
        if (json_viewer.is_null(row) || path_viewer.is_null(row)) {
            result.append_null();
            continue;
        }
        JsonValue* json_value = json_viewer.value(row);
        auto path_value = path_viewer.value(row);

        auto jsonpath = get_prepared_or_parse(context, path_value, &stored_path);
        if (!jsonpath.ok()) {
            VLOG(2) << "parse json path failed: " << path_value;
            result.append_null();
            continue;
        }

        builder.clear();
        vpack::Slice slice = JsonPath::extract(json_value, *jsonpath.value(), &builder);
        if (scalar_type_only && !is_slice_scalar_type(slice)) {
            result.append_null();
        } else {
            Status st = cast_vpjson_to<ResultType, false>(slice, result);
            if (!st.ok()) {
                result.append_null();
                continue;
            }
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_exists(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    const auto* cc = ColumnHelper::get_data_column(columns[0].get());
    const JsonColumn* js = down_cast<const JsonColumn*>(cc);
    if (js->is_flat_json()) {
        return _flat_json_exists(context, columns);
    }
    return _full_json_exists(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::_flat_json_exists(FunctionContext* context, const Columns& columns) {
    // exists is don't care flat type
    ASSIGN_OR_RETURN(auto flat_column, _extract_from_flat_json<TYPE_UNKNOWN>(context, columns));
    size_t rows = columns[0]->size();
    auto* state = get_native_json_state(context);
    if (state->is_partial_match) {
        auto json_viewer = ColumnViewer<TYPE_JSON>(flat_column);
        ColumnBuilder<TYPE_BOOLEAN> result(rows);

        JsonPath stored_path;
        for (int row = 0; row < rows; row++) {
            if (columns[0]->is_null(row)) {
                result.append_null();
                continue;
            }
            if (json_viewer.is_null(row) || json_viewer.value(row) == nullptr) {
                result.append(0);
                continue;
            }
            JsonValue* json_value = json_viewer.value(row);
            vpack::Builder builder;
            vpack::Slice slice = JsonPath::extract(json_value, state->real_path, &builder);
            result.append(!slice.isNone());
        }
        return result.build(ColumnHelper::is_all_const(columns));
    } else {
        ColumnBuilder<TYPE_BOOLEAN> result(rows);
        for (size_t row = 0; row < rows; ++row) {
            if (columns[0]->is_null(row)) {
                // only the json value is null, return null
                result.append_null();
                continue;
            }
            result.append(!flat_column->is_null(row));
        }
        return result.build(ColumnHelper::is_all_const(columns));
    }
}

StatusOr<ColumnPtr> JsonFunctions::_full_json_exists(FunctionContext* context, const Columns& columns) {
    auto num_rows = columns[0]->size();
    auto json_viewer = ColumnViewer<TYPE_JSON>(columns[0]);
    auto path_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    ColumnBuilder<TYPE_BOOLEAN> result(num_rows);

    JsonPath stored_path;
    for (int row = 0; row < num_rows; row++) {
        if (json_viewer.is_null(row) || json_viewer.value(row) == nullptr || path_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        JsonValue* json_value = json_viewer.value(row);
        Slice path_str = path_viewer.value(row);
        auto jsonpath = get_prepared_or_parse(context, path_str, &stored_path);

        if (!jsonpath.ok()) {
            result.append_null();
            VLOG(2) << "parse json path failed: " << path_str;
            continue;
        }
        VLOG(2) << "json_exists for  " << path_str << " of " << json_value->to_string_uncheck();
        vpack::Builder builder;
        vpack::Slice slice = JsonPath::extract(json_value, *jsonpath.value(), &builder);
        result.append(!slice.isNone());
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_contains(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto num_rows = columns[0]->size();
    auto target_viewer = ColumnViewer<TYPE_JSON>(columns[0]);
    auto candidate_viewer = ColumnViewer<TYPE_JSON>(columns[1]);
    ColumnBuilder<TYPE_BOOLEAN> result(num_rows);

    for (int row = 0; row < num_rows; row++) {
        if (target_viewer.is_null(row) || target_viewer.value(row) == nullptr || candidate_viewer.is_null(row) ||
            candidate_viewer.value(row) == nullptr) {
            result.append_null();
            continue;
        }

        JsonValue* target_json = target_viewer.value(row);
        JsonValue* candidate_json = candidate_viewer.value(row);

        // Check if target contains candidate
        bool contains = json_value_contains(target_json, candidate_json);
        result.append(contains);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_array_empty(FunctionContext* context, const Columns& columns) {
    RETURN_IF(columns.size() != 0, Status::InvalidArgument("json_array_empty requires none parameter"));
    ColumnBuilder<TYPE_JSON> result(1);
    JsonValue json(vpack::Slice::emptyArraySlice());
    result.append(std::move(json));
    return result.build(true);
}

StatusOr<ColumnPtr> JsonFunctions::json_array(FunctionContext* context, const Columns& columns) {
    namespace vpack = arangodb::velocypack;

    DCHECK_GT(columns.size(), 0);

    size_t rows = columns[0]->size();
    ColumnBuilder<TYPE_JSON> result(rows);
    std::vector<ColumnViewer<TYPE_JSON>> viewers;
    for (auto& col : columns) {
        viewers.emplace_back(col);
    }

    for (int row = 0; row < rows; row++) {
        vpack::Builder builder;
        {
            vpack::ArrayBuilder ab(&builder);
            for (auto& view : viewers) {
                if (view.is_null(row)) {
                    builder.add(vpack::Value(vpack::ValueType::Null));
                } else {
                    JsonValue* json = view.value(row);
                    builder.add(json->to_vslice());
                }
            }
        }
        vpack::Slice json_slice = builder.slice();
        JsonValue json(json_slice);
        result.append(std::move(json));
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_object_empty(FunctionContext* context, const Columns& columns) {
    RETURN_IF(0 != columns.size(), Status::InvalidArgument("json_object_empty requires 0 arguments"));
    ColumnBuilder<TYPE_JSON> result(1);
    JsonValue json(vpack::Slice::emptyObjectSlice());
    result.append(std::move(json));
    return result.build(true);
}

StatusOr<ColumnPtr> JsonFunctions::json_object(FunctionContext* context, const Columns& columns) {
    namespace vpack = arangodb::velocypack;

    DCHECK_GT(columns.size(), 0);

    size_t rows = columns[0]->size();
    ColumnBuilder<TYPE_JSON> result(rows);
    std::vector<ColumnViewer<TYPE_JSON>> viewers;
    for (auto& col : columns) {
        viewers.emplace_back(col);
    }

    for (int row = 0; row < rows; row++) {
        vpack::Builder builder;
        bool ok = false;
        {
            vpack::ObjectBuilder ob(&builder);
            for (int i = 0; i < viewers.size(); i += 2) {
                if (viewers[i].is_null(row)) {
                    ok = false;
                    break;
                }

                JsonValue* field_name = viewers[i].value(row);
                vpack::Slice field_name_slice = field_name->to_vslice();
                DCHECK(field_name != nullptr);

                if (!field_name_slice.isString()) {
                    VLOG(2) << "nonstring json field name" << field_name->to_string_uncheck();
                    ok = false;
                    break;
                }
                if (field_name_slice.stringRef().length() == 0) {
                    VLOG(2) << "json field name could not be empty string" << field_name->to_string_uncheck();
                    ok = false;
                    break;
                }
                if (i + 1 < viewers.size() && !viewers[i + 1].is_null(row)) {
                    JsonValue* field_value = viewers[i + 1].value(row);
                    DCHECK(field_value != nullptr);
                    builder.add(field_name->to_vslice().stringRef(), field_value->to_vslice());
                } else {
                    VLOG(2) << "field value not exists, patch a null value" << field_name->to_string_uncheck();
                    builder.add(field_name->to_vslice().stringRef(), vpack::Value(vpack::ValueType::Null));
                }
                ok = true;
            }
        }
        if (ok) {
            vpack::Slice json_slice = builder.slice();
            JsonValue json(json_slice);
            result.append(std::move(json));
        } else {
            result.append_null();
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_length(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    const auto* cc = ColumnHelper::get_data_column(columns[0].get());
    const JsonColumn* js = down_cast<const JsonColumn*>(cc);
    if (js->is_flat_json()) {
        return _flat_json_length(context, columns);
    }
    return _full_json_length(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::_flat_json_length(FunctionContext* context, const Columns& columns) {
    ASSIGN_OR_RETURN(auto flat_column, _extract_from_flat_json<TYPE_JSON>(context, columns));
    size_t rows = columns[0]->size();

    auto* state = get_native_json_state(context);
    if (state->is_partial_match) {
        ColumnBuilder<TYPE_INT> result(rows);
        ColumnViewer<TYPE_JSON> json_viewer(flat_column);

        JsonPath stored_path;
        for (size_t row = 0; row < rows; row++) {
            if (columns[0]->is_null(row)) {
                result.append_null();
                continue;
            }
            if (json_viewer.is_null(row)) {
                // A missing prefix is an absent path, not a SQL NULL input document.
                result.append(0);
                continue;
            }

            JsonValue* json = json_viewer.value(row);
            vpack::Slice target_slice;
            vpack::Builder builder;
            target_slice = JsonPath::extract(json, state->real_path, &builder);

            if (target_slice.isObject() || target_slice.isArray()) {
                result.append(target_slice.length());
            } else if (target_slice.isNone()) {
                result.append(0);
            } else {
                result.append(1);
            }
        }
        return result.build(ColumnHelper::is_all_const(columns));
    } else {
        // full match
        ColumnViewer<TYPE_JSON> viewer(flat_column);
        ColumnBuilder<TYPE_INT> result(rows);
        DCHECK_EQ(state->flat_column_type, TYPE_JSON);
        for (size_t row = 0; row < rows; ++row) {
            if (columns[0]->is_null(row)) {
                // only the json value is null, return null
                result.append_null();
                continue;
            }
            if (viewer.is_null(row)) {
                result.append(0);
                continue;
            }
            vpack::Slice slice = viewer.value(row)->to_vslice();
            if (slice.isObject() || slice.isArray()) {
                result.append(slice.length());
            } else if (slice.isNone()) {
                result.append(0);
            } else {
                result.append(1);
            }
        }
        return result.build(ColumnHelper::is_all_const(columns));
    }
}

StatusOr<ColumnPtr> JsonFunctions::_full_json_length(FunctionContext* context, const Columns& columns) {
    DCHECK_GT(columns.size(), 0);
    size_t rows = columns[0]->size();
    ColumnBuilder<TYPE_INT> result(rows);
    ColumnViewer<TYPE_JSON> json_column(columns[0]);

    std::unique_ptr<ColumnViewer<TYPE_VARCHAR>> path_viewer;
    if (columns.size() >= 2) {
        path_viewer = std::make_unique<ColumnViewer<TYPE_VARCHAR>>(columns[1]);
    }

    JsonPath stored_path;
    for (size_t row = 0; row < rows; row++) {
        if (json_column.is_null(row)) {
            result.append_null();
            continue;
        }

        JsonValue* json = json_column.value(row);
        vpack::Slice target_slice;
        vpack::Builder builder;
        if (!path_viewer || path_viewer->value(row).empty()) {
            target_slice = json->to_vslice();
        } else {
            Slice path_str = path_viewer->value(row);
            auto jsonpath = get_prepared_or_parse(context, path_str, &stored_path);
            if (UNLIKELY(!jsonpath.ok())) {
                result.append_null();
                continue;
            }

            target_slice = JsonPath::extract(json, *jsonpath.value(), &builder);
        }

        if (target_slice.isObject() || target_slice.isArray()) {
            result.append(target_slice.length());
        } else if (target_slice.isNone()) {
            result.append(0);
        } else {
            result.append(1);
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::json_keys(FunctionContext* context, const Columns& columns) {
    // An all-NULL argument is a const column whose data column is no JsonColumn, so it must not reach the
    // is_flat_json() probe below
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    if (columns.size() < 2) {
        return _json_keys_without_path(context, columns);
    }

    const auto* cc = ColumnHelper::get_data_column(columns[0].get());
    const JsonColumn* js = down_cast<const JsonColumn*>(cc);
    if (js->is_flat_json()) {
        return _flat_json_keys_with_path(context, columns);
    }

    return _full_json_keys_with_path(context, columns);
}

StatusOr<ColumnPtr> JsonFunctions::_flat_json_keys_with_path(FunctionContext* context, const Columns& columns) {
    ASSIGN_OR_RETURN(auto flat_column, _extract_from_flat_json<TYPE_JSON>(context, columns));
    auto* state = get_native_json_state(context);
    size_t rows = columns[0]->size();
    if (state->is_partial_match) {
        ColumnViewer<TYPE_JSON> json_viewer(flat_column);
        ColumnBuilder<TYPE_JSON> result(rows);

        for (size_t row = 0; row < rows; ++row) {
            if (columns[0]->is_null(row) || json_viewer.is_null(row)) {
                result.append_null();
                continue;
            }

            JsonValue* json = json_viewer.value(row);
            vpack::Builder builder;
            auto slice = JsonPath::extract(json, state->real_path, &builder);

            if (!slice.isObject()) {
                result.append_null();
            } else {
                vpack::Builder builder;
                {
                    vpack::ArrayBuilder ab(&builder);
                    for (const auto& iter : vpack::ObjectIterator(slice)) {
                        std::string key = iter.key.copyString();
                        ab->add(vpack::Value(key));
                    }
                }
                vpack::Slice json_array = builder.slice();
                result.append(JsonValue(json_array));
            }
        }
        return result.build(ColumnHelper::is_all_const(columns));
    } else {
        // full match
        ColumnViewer<TYPE_JSON> json_viewer(flat_column);
        ColumnBuilder<TYPE_JSON> result(rows);

        for (size_t row = 0; row < rows; ++row) {
            if (columns[0]->is_null(row) || json_viewer.is_null(row)) {
                result.append_null();
                continue;
            }
            vpack::Slice slice = json_viewer.value(row)->to_vslice();
            if (!slice.isObject()) {
                result.append_null();
            } else {
                vpack::Builder builder;
                {
                    vpack::ArrayBuilder ab(&builder);
                    for (const auto& iter : vpack::ObjectIterator(slice)) {
                        std::string key = iter.key.copyString();
                        ab->add(vpack::Value(key));
                    }
                }
                vpack::Slice json_array = builder.slice();
                result.append(JsonValue(json_array));
            }
        }
        return result.build(ColumnHelper::is_all_const(columns));
    }
}

StatusOr<ColumnPtr> JsonFunctions::_full_json_keys_with_path(FunctionContext* context, const Columns& columns) {
    auto rows = columns[0]->size();
    auto json_viewer = ColumnViewer<TYPE_JSON>(columns[0]);
    ColumnBuilder<TYPE_JSON> result(rows);
    ColumnViewer<TYPE_VARCHAR> path_viewer(columns[1]);
    JsonPath stored_path;

    for (size_t row = 0; row < rows; row++) {
        if (json_viewer.is_null(row) || json_viewer.value(row) == nullptr) {
            result.append_null();
            continue;
        }

        JsonValue* json_value = json_viewer.value(row);
        vpack::Slice vslice;
        vpack::Builder extract_builder;
        Slice path_str = path_viewer.value(row);
        auto jsonpath = get_prepared_or_parse(context, path_str, &stored_path);
        if (UNLIKELY(!jsonpath.ok())) {
            result.append_null();
            continue;
        }

        vslice = JsonPath::extract(json_value, *jsonpath.value(), &extract_builder);

        if (!vslice.isObject()) {
            result.append_null();
        } else {
            vpack::Builder builder;
            {
                vpack::ArrayBuilder ab(&builder);
                for (const auto& iter : vpack::ObjectIterator(vslice)) {
                    std::string key = iter.key.copyString();
                    ab->add(vpack::Value(key));
                }
            }
            vpack::Slice json_array = builder.slice();
            result.append(JsonValue(json_array));
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::_json_keys_without_path(FunctionContext* context, const Columns& columns) {
    auto rows = columns[0]->size();
    auto json_viewer = ColumnViewer<TYPE_JSON>(columns[0]);
    ColumnBuilder<TYPE_JSON> result(rows);

    JsonPath stored_path;

    for (size_t row = 0; row < rows; row++) {
        if (json_viewer.is_null(row) || json_viewer.value(row) == nullptr) {
            result.append_null();
            continue;
        }

        JsonValue* json_value = json_viewer.value(row);
        vpack::Slice vslice;
        vpack::Builder extract_builder;
        vslice = json_value->to_vslice();
        if (!vslice.isObject()) {
            result.append_null();
        } else {
            vpack::Builder builder;
            {
                vpack::ArrayBuilder ab(&builder);
                for (const auto& iter : vpack::ObjectIterator(vslice)) {
                    std::string key = iter.key.copyString();
                    ab->add(vpack::Value(key));
                }
            }
            vpack::Slice json_array = builder.slice();
            result.append(JsonValue(json_array));
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

static void build_path_lookup_structures(const std::vector<JsonPath>& valid_paths,
                                         std::unordered_set<std::string>& exact_paths_to_remove,
                                         std::unordered_set<std::string>& prefix_paths_to_remove);

static StatusOr<JsonValue> _remove_json_paths_core(JsonValue* json_value,
                                                   const std::unordered_set<std::string>& exact_paths_to_remove,
                                                   const std::unordered_set<std::string>& prefix_paths_to_remove,
                                                   vpack::Builder* builder);

StatusOr<ColumnPtr> JsonFunctions::json_remove(FunctionContext* context, const Columns& columns) {
    // Like MySQL, a NULL document or path makes the result NULL. A constant NULL argument returns here; a NULL in a
    // nullable path column is handled per row below.
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    RETURN_IF(columns.size() < 2,
              Status::InvalidArgument("json_remove requires at least 2 arguments: json_doc and path"));

    size_t rows = columns[0]->size();
    ColumnBuilder<TYPE_JSON> result(rows);
    ColumnViewer<TYPE_JSON> json_viewer(columns[0]);

    // Get all path arguments
    std::vector<ColumnViewer<TYPE_VARCHAR>> path_viewers;
    for (size_t i = 1; i < columns.size(); i++) {
        path_viewers.emplace_back(columns[i]);
    }

    // Parse all valid paths once at the beginning to amortize parsing overhead
    std::vector<JsonPath> valid_paths;
    bool all_paths_constant = true;

    for (size_t path_idx = 0; path_idx < path_viewers.size(); path_idx++) {
        // Check if this path column is constant
        bool is_constant = columns[path_idx + 1]->is_constant();

        if (is_constant) {
            // For constant paths, parse once and reuse
            if (!path_viewers[path_idx].is_null(0)) {
                Slice path_str = path_viewers[path_idx].value(0);
                auto jsonpath = JsonPath::parse(path_str);
                if (jsonpath.ok()) {
                    valid_paths.emplace_back(jsonpath.value());
                }
            }
        } else {
            all_paths_constant = false;
        }
    }

    // Build lookup structures once for constant paths to amortize construction overhead
    std::unordered_set<std::string> exact_paths_to_remove;
    std::unordered_set<std::string> prefix_paths_to_remove;
    build_path_lookup_structures(valid_paths, exact_paths_to_remove, prefix_paths_to_remove);

    for (size_t row = 0; row < rows; row++) {
        if (json_viewer.is_null(row) || json_viewer.value(row) == nullptr) {
            result.append_null();
            continue;
        }
        JsonValue* json_value = json_viewer.value(row);

        // Create new JSON with paths removed
        vpack::Builder builder;

        if (all_paths_constant) {
            // All paths are constant, use pre-built lookup structures directly
            ASSIGN_OR_RETURN(auto removed_json, _remove_json_paths_core(json_value, exact_paths_to_remove,
                                                                        prefix_paths_to_remove, &builder));
            result.append(std::move(removed_json));
        } else {
            // Some paths are non-constant, parse them for each row
            std::vector<JsonPath> row_paths = valid_paths; // Start with pre-parsed constant paths
            bool has_null_path = false;

            for (size_t path_idx = 0; path_idx < path_viewers.size(); path_idx++) {
                if (columns[path_idx + 1]->is_constant()) {
                    continue;
                }
                // Parse non-constant paths for each row; a NULL path makes the row NULL
                if (path_viewers[path_idx].is_null(row)) {
                    has_null_path = true;
                    break;
                }
                Slice path_str = path_viewers[path_idx].value(row);
                auto jsonpath = JsonPath::parse(path_str);
                if (jsonpath.ok()) {
                    row_paths.emplace_back(jsonpath.value());
                }
            }
            if (has_null_path) {
                result.append_null();
                continue;
            }

            // Build lookup structures for this row (including non-constant paths)
            std::unordered_set<std::string> row_exact_paths = exact_paths_to_remove;
            std::unordered_set<std::string> row_prefix_paths = prefix_paths_to_remove;

            // Add lookup structures for non-constant paths
            std::vector<JsonPath> non_constant_paths;
            for (size_t i = valid_paths.size(); i < row_paths.size(); i++) {
                non_constant_paths.push_back(row_paths[i]);
            }
            build_path_lookup_structures(non_constant_paths, row_exact_paths, row_prefix_paths);

            ASSIGN_OR_RETURN(auto removed_json,
                             _remove_json_paths_core(json_value, row_exact_paths, row_prefix_paths, &builder));
            result.append(std::move(removed_json));
        }
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

// Helper function to build lookup structures for path removal
// Length-prefix object keys so that a literal key such as "a.b" or "a[0]"
// cannot collide with multiple path pieces or an array selector. These are
// internal lookup keys, not JSONPath strings; both writers below use the same
// encoding. In particular, JsonPath::to_string() loses key boundaries.
static void append_json_remove_key(std::string& path, const std::string& key) {
    path.push_back('/');
    path.append(std::to_string(key.size()));
    path.push_back(':');
    path.append(key);
}

static void build_path_lookup_structures(const std::vector<JsonPath>& valid_paths,
                                         std::unordered_set<std::string>& exact_paths_to_remove,
                                         std::unordered_set<std::string>& prefix_paths_to_remove) {
    for (const auto& remove_path : valid_paths) {
        // Build exact and prefix lookups from the same encoded path pieces.
        std::string current_prefix = "$";
        for (size_t i = 0; i < remove_path.paths.size(); i++) {
            const auto& piece = remove_path.paths[i];

            // Add the key part (skip the root "$" piece)
            if (!piece.key.empty() && piece.key != "$") {
                append_json_remove_key(current_prefix, piece.key);
            }

            // Add the path before array selector
            prefix_paths_to_remove.insert(current_prefix);

            // Add array selector if present
            if (piece.array_selector) {
                current_prefix += piece.array_selector->to_string();
                prefix_paths_to_remove.insert(current_prefix);
            }
        }
        exact_paths_to_remove.insert(std::move(current_prefix));
    }
}

// Core function that performs the actual JSON removal work
static StatusOr<JsonValue> _remove_json_paths_core(JsonValue* json_value,
                                                   const std::unordered_set<std::string>& exact_paths_to_remove,
                                                   const std::unordered_set<std::string>& prefix_paths_to_remove,
                                                   vpack::Builder* builder) {
    namespace vpack = arangodb::velocypack;

    vpack::Slice original_slice = json_value->to_vslice();

    // New recursive writers that build directly into `builder` to avoid returning slices
    std::function<void(vpack::Builder*, vpack::Slice, const std::string&)> append_object_fields;
    std::function<void(vpack::Builder*, vpack::Slice, const std::string&)> append_array_elements;

    append_object_fields = [&](vpack::Builder* out, vpack::Slice obj_slice, const std::string& current_path) {
        for (auto it : vpack::ObjectIterator(obj_slice)) {
            std::string key = it.key.copyString();
            std::string child_path = current_path;
            append_json_remove_key(child_path, key);

            // Exact match: drop the key
            if (exact_paths_to_remove.find(child_path) != exact_paths_to_remove.end()) {
                continue;
            }

            vpack::Slice value = it.value;
            if (value.isNone()) {
                continue;
            }

            bool needs_recursion = (value.isObject() || value.isArray()) &&
                                   (prefix_paths_to_remove.find(child_path) != prefix_paths_to_remove.end());

            if (!needs_recursion) {
                out->add(key, value);
                continue;
            }

            if (value.isObject()) {
                vpack::ObjectBuilder child(out, key);
                append_object_fields(out, value, child_path);
            } else {
                vpack::ArrayBuilder child(out, key);
                append_array_elements(out, value, child_path);
            }
        }
    };

    append_array_elements = [&](vpack::Builder* out, vpack::Slice arr_slice, const std::string& current_path) {
        size_t array_size = arr_slice.length();
        for (size_t index = 0; index < array_size; ++index) {
            std::string child_path = current_path + "[" + std::to_string(index) + "]";

            // Exact match: drop the element
            if (exact_paths_to_remove.find(child_path) != exact_paths_to_remove.end()) {
                continue;
            }

            vpack::Slice element = arr_slice.at(index);
            if (element.isNone()) {
                continue;
            }

            bool needs_recursion = (element.isObject() || element.isArray()) &&
                                   (prefix_paths_to_remove.find(child_path) != prefix_paths_to_remove.end());

            if (!needs_recursion) {
                out->add(element);
                continue;
            }

            if (element.isObject()) {
                vpack::ObjectBuilder child(out);
                append_object_fields(out, element, child_path);
            } else {
                vpack::ArrayBuilder child(out);
                append_array_elements(out, element, child_path);
            }
        }
    };

    if (original_slice.isObject()) {
        vpack::ObjectBuilder ob(builder);
        append_object_fields(builder, original_slice, "$");
    } else if (original_slice.isArray()) {
        vpack::ArrayBuilder ab(builder);
        append_array_elements(builder, original_slice, "$");
    } else {
        builder->add(original_slice);
    }

    return JsonValue(builder->slice());
}

StatusOr<ColumnPtr> JsonFunctions::is_json_scalar(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    size_t rows = columns[0]->size();
    ColumnViewer<TYPE_JSON> json_viewer(columns[0]);
    ColumnBuilder<TYPE_BOOLEAN> result(rows);

    for (size_t row = 0; row < rows; row++) {
        if (json_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        JsonValue* json = json_viewer.value(row);
        vpack::Slice slice = json->to_vslice();

        // A scalar is any value that is not an object, array
        bool is_scalar = is_slice_scalar_type(slice);
        result.append(is_scalar);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> JsonFunctions::to_json(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    return cast_nested_to_json(columns[0], context->allow_throw_exception());
}

bool JsonFunctions::json_value_contains(JsonValue* target, JsonValue* candidate) {
    if (target == nullptr || candidate == nullptr) {
        return false;
    }

    vpack::Slice target_slice = target->to_vslice();
    vpack::Slice candidate_slice = candidate->to_vslice();

    return json_slice_contains(target_slice, candidate_slice);
}

/**
 * Class to handle JSON containment logic with recursive helper methods.
 * 
 * This class implements the JSON_CONTAINS function logic, which checks if a target JSON
 * document contains a candidate JSON value or subdocument. The containment rules are:
 * 
 * 1. For scalar values: exact equality
 * 2. For objects: target must contain all key-value pairs from candidate
 * 3. For arrays: 
 *    - If candidate is array: target must contain all elements from candidate
 *    - If candidate is object: target must contain all key-value pairs from candidate
 *      (distributed across array elements)
 *    - If candidate is scalar: target must contain the scalar value
 * 4. For nested structures: recursive containment checking
 */
class JsonContainmentChecker {
public:
    // Main recursive function to check if target slice contains candidate slice
    static bool contains(const arangodb::velocypack::Slice& target, const arangodb::velocypack::Slice& candidate) {
        // Handle null cases
        if (candidate.isNull()) {
            return true;
        }
        if (target.isNull()) {
            return false;
        }

        // Direct equality check
        if (JsonValue::compare(target, candidate) == 0) {
            return true;
        }

        // Handle different type combinations using recursion
        if (target.isObject() && candidate.isObject()) {
            return check_object_contains_object(target, candidate);
        }

        if (target.isArray()) {
            if (candidate.isArray()) {
                return check_array_contains_array(target, candidate);
            } else if (candidate.isObject()) {
                return check_array_contains_distributed_object(target, candidate);
            } else {
                return check_array_contains_value(target, candidate);
            }
        }

        // For scalar values, they must be equal (already checked above)
        return false;
    }

private:
    // Check if an object contains all key-value pairs from another object
    static bool check_object_contains_object(const arangodb::velocypack::Slice& target,
                                             const arangodb::velocypack::Slice& candidate) {
        for (auto const& item : arangodb::velocypack::ObjectIterator(candidate)) {
            std::string key = item.key.copyString();
            if (!target.hasKey(key) || JsonValue::compare(target.get(key), item.value) != 0) {
                return false;
            }
        }
        return true;
    }

    // Check if an array contains all elements from another array
    static bool check_array_contains_array(const arangodb::velocypack::Slice& target,
                                           const arangodb::velocypack::Slice& candidate) {
        for (auto const& cand_item : arangodb::velocypack::ArrayIterator(candidate)) {
            bool found = false;
            for (auto const& target_item : arangodb::velocypack::ArrayIterator(target)) {
                if (contains(target_item, cand_item)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return false;
            }
        }
        return true;
    }

    // Check if an array contains a single value (scalar or object)
    static bool check_array_contains_value(const arangodb::velocypack::Slice& target,
                                           const arangodb::velocypack::Slice& candidate) {
        for (auto const& target_item : arangodb::velocypack::ArrayIterator(target)) {
            if (contains(target_item, candidate)) {
                return true;
            }
        }
        return false;
    }

    // Check distributed containment: if all key-value pairs from candidate object
    // can be found somewhere in the target array
    static bool check_array_contains_distributed_object(const arangodb::velocypack::Slice& target,
                                                        const arangodb::velocypack::Slice& candidate) {
        for (auto const& cand_item : arangodb::velocypack::ObjectIterator(candidate)) {
            std::string key = cand_item.key.copyString();
            bool found = false;
            for (auto const& target_item : arangodb::velocypack::ArrayIterator(target)) {
                if (target_item.isObject() && target_item.hasKey(key) &&
                    JsonValue::compare(target_item.get(key), cand_item.value) == 0) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return false;
            }
        }
        return true;
    }
};

// Main recursive function to check if target slice contains candidate slice
static bool json_slice_contains(const arangodb::velocypack::Slice& target,
                                const arangodb::velocypack::Slice& candidate) {
    return JsonContainmentChecker::contains(target, candidate);
}

static bool _json_set_recursive(arangodb::velocypack::Builder& builder, arangodb::velocypack::Slice slice,
                                const std::vector<JsonPathPiece>& paths, size_t depth,
                                arangodb::velocypack::Slice new_value) {
    namespace vpack = arangodb::velocypack;

    if (depth >= paths.size()) {
        builder.add(new_value);
        return true;
    }

    const auto& piece = paths[depth];
    bool is_last_step = (depth == paths.size() - 1);

    bool has_selector = (piece.array_selector && piece.array_selector->type != ArraySelectorType::NONE);

    if (slice.isObject()) {
        vpack::ObjectBuilder ob(&builder);
        std::string target_key = piece.key;
        bool found = false;

        for (auto it : vpack::ObjectIterator(slice)) {
            if (it.key.isEqualString(target_key)) {
                found = true;
                builder.add(vpack::Value(it.key.copyString()));

                if (has_selector) {
                    if (it.value.isArray()) {
                        vpack::ArrayBuilder ab(&builder);
                        int target_idx = -1;
                        if (piece.array_selector->type == ArraySelectorType::SINGLE) {
                            target_idx = down_cast<ArraySelectorSingle*>(piece.array_selector.get())->index;
                        }

                        size_t array_len = it.value.length();
                        if (target_idx != -1) {
                            for (size_t i = 0; i < array_len; ++i) {
                                if (i == target_idx) {
                                    if (is_last_step) {
                                        builder.add(new_value);
                                    } else {
                                        _json_set_recursive(builder, it.value.at(i), paths, depth + 1, new_value);
                                    }
                                } else {
                                    builder.add(it.value.at(i));
                                }
                            }
                            if (is_last_step && static_cast<size_t>(target_idx) >= array_len) {
                                builder.add(new_value);
                            }
                        } else {
                            for (auto arr_it : vpack::ArrayIterator(it.value)) {
                                builder.add(arr_it);
                            }
                        }
                    } else {
                        builder.add(it.value);
                    }
                } else {
                    if (is_last_step) {
                        builder.add(new_value);
                    } else {
                        _json_set_recursive(builder, it.value, paths, depth + 1, new_value);
                    }
                }
            } else {
                builder.add(it.key.copyString(), it.value);
            }
        }
        if (!found && is_last_step && !has_selector) {
            builder.add(target_key, new_value);
        }
        return true;

    } else if (slice.isArray()) {
        // A field selector cannot be applied to an array. In particular, do not
        // treat $.arr[0] as $[0] when the current value has no object field arr.
        // The parser keeps "$" on the first root-array selector ($[0]); later
        // selectors in a multidimensional array path have an empty key.
        if (!piece.key.empty() && !(depth == 1 && piece.key == "$")) {
            builder.add(slice);
            return true;
        }
        vpack::ArrayBuilder ab(&builder);
        int target_idx = -1;

        if (has_selector && piece.array_selector->type == ArraySelectorType::SINGLE) {
            target_idx = down_cast<ArraySelectorSingle*>(piece.array_selector.get())->index;
        }

        size_t array_len = slice.length();
        if (target_idx != -1) {
            for (size_t i = 0; i < array_len; ++i) {
                if (i == target_idx) {
                    if (is_last_step) {
                        builder.add(new_value);
                    } else {
                        _json_set_recursive(builder, slice.at(i), paths, depth + 1, new_value);
                    }
                } else {
                    builder.add(slice.at(i));
                }
            }
            if (is_last_step && static_cast<size_t>(target_idx) >= array_len) {
                builder.add(new_value);
            }
        } else {
            for (auto it : vpack::ArrayIterator(slice)) {
                builder.add(it);
            }
        }
        return true;
    } else {
        builder.add(slice);
        return true;
    }
}

static StatusOr<JsonValue> _json_set_one_path(JsonValue* json_val, const JsonPath& path, JsonValue* new_val_json) {
    if (path.paths.empty()) {
        return *json_val;
    }

    if (path.paths.size() == 1 && path.paths[0].key == "$" &&
        (!path.paths[0].array_selector || path.paths[0].array_selector->type == ArraySelectorType::NONE)) {
        return *new_val_json;
    }

    arangodb::velocypack::Builder builder;
    arangodb::velocypack::Slice root = json_val->to_vslice();

    bool root_has_selector =
            (path.paths[0].array_selector && path.paths[0].array_selector->type == ArraySelectorType::SINGLE);

    if (root_has_selector && !root.isArray()) {
        return *json_val;
    }

    if (root_has_selector && root.isArray()) {
        vpack::ArrayBuilder ab(&builder);
        int target_idx = down_cast<ArraySelectorSingle*>(path.paths[0].array_selector.get())->index;

        size_t len = root.length();
        bool is_last_step = (path.paths.size() == 1);

        for (size_t i = 0; i < len; ++i) {
            if (i == target_idx) {
                if (is_last_step) {
                    builder.add(new_val_json->to_vslice());
                } else {
                    _json_set_recursive(builder, root.at(i), path.paths, 1, new_val_json->to_vslice());
                }
            } else {
                builder.add(root.at(i));
            }
        }
        if (is_last_step && static_cast<size_t>(target_idx) >= len) {
            builder.add(new_val_json->to_vslice());
        }
    } else {
        _json_set_recursive(builder, root, path.paths, 1, new_val_json->to_vslice());
    }

    return JsonValue(builder.slice());
}

StatusOr<ColumnPtr> JsonFunctions::json_set(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    if (columns.size() < 3 || (columns.size() - 1) % 2 != 0) {
        return Status::InvalidArgument("json_set requires arguments as: json_doc, path, val, [path, val]...");
    }

    size_t rows = columns[0]->size();
    ColumnBuilder<TYPE_JSON> result(rows);
    ColumnViewer<TYPE_JSON> json_viewer(columns[0]);

    std::vector<ColumnViewer<TYPE_JSON>> path_viewers;
    std::vector<ColumnViewer<TYPE_JSON>> val_viewers;

    for (size_t i = 1; i < columns.size(); i += 2) {
        path_viewers.emplace_back(columns[i]);
        val_viewers.emplace_back(columns[i + 1]);
    }

    for (size_t row = 0; row < rows; ++row) {
        if (json_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        JsonValue current_doc = *json_viewer.value(row);
        bool null_arg = false;

        for (size_t i = 0; i < path_viewers.size(); ++i) {
            if (path_viewers[i].is_null(row) || val_viewers[i].is_null(row)) {
                null_arg = true;
                break;
            }

            JsonValue* path_json = path_viewers[i].value(row);
            arangodb::velocypack::Slice path_slice = path_json->to_vslice();

            if (!path_slice.isString()) {
                null_arg = true;
                break;
            }
            std::string path_str = path_slice.copyString();

            auto res = JsonPath::parse(Slice(path_str));
            if (!res.ok()) {
                null_arg = true;
                break;
            }
            const JsonPath& json_path = res.value();

            JsonValue* new_val = val_viewers[i].value(row);

            auto status_or = _json_set_one_path(&current_doc, json_path, new_val);
            if (status_or.ok()) {
                current_doc = status_or.value();
            }
        }

        if (null_arg) {
            result.append_null();
        } else {
            result.append(std::move(current_doc));
        }
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

bool JsonFunctions::is_slice_scalar_type(const vpack::Slice& slice) {
    // A slice is scalar if it's number or string or boolean
    return !slice.isObject() && !slice.isArray();
}

} // namespace starrocks

#include "gen_cpp/opcode/JsonFunctions.inc"
