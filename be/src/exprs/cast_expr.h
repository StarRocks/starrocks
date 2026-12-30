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
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "base/types/int128.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/runtime_type_traits.h"
#include "column/variant_path_parser.h"
#include "column/vectorized_fwd.h"
#include "exprs/column_ref.h"
#include "exprs/expr.h"
#include "jsonpath.h"
#include "types/type_descriptor.h"

namespace starrocks {

class VectorizedCastExprFactory {
public:
    static Expr* from_thrift(const TExprNode& node, bool exception_if_failed = false) {
        return from_thrift(nullptr, node, exception_if_failed);
    }

    // The pool is used for intermediate expression, but not the returned expression
    static Expr* from_thrift(ObjectPool* pool, const TExprNode& node, bool exception_if_failed = false);

    static Expr* from_type(const TypeDescriptor& from, const TypeDescriptor& to, Expr* child, ObjectPool* pool,
                           bool exception_if_failed = false);

private:
    // parent: the cast of an ARRAY, MAP or STRUCT that this one casts an element of
    static StatusOr<Expr*> create_cast_expr(ObjectPool* pool, const TypeDescriptor& from_type,
                                            const TypeDescriptor& cast_type, bool allow_throw_exception,
<<<<<<< HEAD
                                            bool cast_by_name = false);
=======
                                            bool cast_by_name = false, const TExprNode* parent = nullptr);
>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
    static StatusOr<Expr*> create_cast_expr(ObjectPool* pool, const TExprNode& node, const TypeDescriptor& from_type,
                                            const TypeDescriptor& to_type, bool allow_throw_exception);
    static Expr* create_json_to_complex_type_cast(ObjectPool* pool, const TExprNode& node, LogicalType from_type,
                                                  LogicalType to_type, bool allow_throw_exception);
    static Expr* create_variant_to_complex_type_cast(ObjectPool* pool, const TExprNode& node, LogicalType from_type,
                                                     LogicalType to_type, bool allow_throw_exception);
    static Expr* create_primitive_cast(ObjectPool* pool, const TExprNode& node, LogicalType from_type,
                                       LogicalType to_type, bool allow_throw_exception);
};

// Cast string to array<ANY>
class CastStringToArray final : public Expr {
public:
    CastStringToArray(const TExprNode& node, Expr* cast_element, TypeDescriptor type_desc, bool throw_exception_if_err)
            : Expr(node),
              _cast_elements_expr(cast_element),
              _cast_to_type_desc(std::move(type_desc)),
              _throw_exception_if_err(throw_exception_if_err) {}
    ~CastStringToArray() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* input_chunk) override;

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastStringToArray>(new CastStringToArray(*this));
        if (_cast_elements_expr != nullptr) {
            cloned->_cast_elements_expr = Expr::copy(pool, _cast_elements_expr);
        }
        return pool->add(cloned.release());
    }

    Status open(RuntimeState* state, ExprContext* context, FunctionContext::FunctionStateScope scope) override;

private:
    // Invoked only by clone.
    CastStringToArray(const CastStringToArray& rhs)
            : Expr(rhs),
              _cast_to_type_desc(rhs._cast_to_type_desc),
              _throw_exception_if_err(rhs._throw_exception_if_err),
              _constant_res(rhs._constant_res != nullptr ? Column::mutate(ColumnPtr(rhs._constant_res)) : nullptr) {}

    Slice _unquote(Slice slice) const;
    Slice _trim(Slice slice) const;

    Expr* _cast_elements_expr = nullptr;
    TypeDescriptor _cast_to_type_desc;
    bool _throw_exception_if_err;
    ColumnPtr _constant_res = nullptr;
};

// Cast JsonArray to array<ANY>
class CastJsonToArray final : public Expr {
public:
    CastJsonToArray(const TExprNode& node, Expr* cast_element, TypeDescriptor type_desc)
            : Expr(node), _cast_elements_expr(cast_element), _cast_to_type_desc(std::move(type_desc)) {}
    ~CastJsonToArray() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* input_chunk) override;

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastJsonToArray>(new CastJsonToArray(*this));
        if (_cast_elements_expr != nullptr) {
            cloned->_cast_elements_expr = Expr::copy(pool, _cast_elements_expr);
        }
        return pool->add(cloned.release());
    }

private:
    // Invoked only by clone.
    CastJsonToArray(const CastJsonToArray& rhs) : Expr(rhs), _cast_to_type_desc(rhs._cast_to_type_desc) {}

    Expr* _cast_elements_expr = nullptr;
    TypeDescriptor _cast_to_type_desc;
};

// Cast Json to struct<ANY>
class CastJsonToStruct final : public Expr {
public:
    CastJsonToStruct(const TExprNode& node, std::vector<Expr*> field_casts)
            : Expr(node), _field_casts(std::move(field_casts)) {
        _json_paths.reserve(_type.field_names.size());
        for (int j = 0; j < _type.field_names.size(); j++) {
            std::string path_string = "$." + _type.field_names[j];
            auto res = JsonPath::parse(Slice(path_string));
            if (!res.ok()) {
                throw std::runtime_error("Failed to parse JSON path: " + path_string);
            }
            _json_paths.emplace_back(res.value());
        }
    }

    ~CastJsonToStruct() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* input_chunk) override;
    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastJsonToStruct>(new CastJsonToStruct(*this));
        cloned->_field_casts.reserve(_field_casts.size());
        for (int i = 0; i < _field_casts.size(); ++i) {
            if (_field_casts[i] != nullptr) {
                cloned->_field_casts.emplace_back(Expr::copy(pool, _field_casts[i]));
            }
        }
        return pool->add(cloned.release());
    }

private:
    // Invoked only by clone.
    CastJsonToStruct(const CastJsonToStruct& rhs) : Expr(rhs), _json_paths(rhs._json_paths) {}

    std::vector<Expr*> _field_casts;
    std::vector<JsonPath> _json_paths;
};

// Cast Json to MAP
class CastJsonToMap final : public Expr {
public:
    CastJsonToMap(const TExprNode& node, Expr* key_cast_expr, Expr* value_cast_expr)
            : Expr(node), _key_cast_expr(key_cast_expr), _value_cast_expr(value_cast_expr) {}

    CastJsonToMap(const CastJsonToMap& rhs) : Expr(rhs) {}

    ~CastJsonToMap() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override { return pool->add(new CastJsonToMap(*this)); }

private:
    // nullptr if MAP key is not TYPE_VARCHAR
    Expr* _key_cast_expr;
    // nullptr if MAP value is not TYPE_JSON
    Expr* _value_cast_expr;
};

// cast one ARRAY to another ARRAY.
// For example.
//   cast ARRAY<tinyint> to ARRAY<int>
class CastArrayExpr final : public Expr {
public:
    CastArrayExpr(const TExprNode& node, Expr* element_cast) : Expr(node), _element_cast(element_cast) {}

    ~CastArrayExpr() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastArrayExpr>(new CastArrayExpr(*this));
        if (_element_cast != nullptr) {
            cloned->_element_cast = Expr::copy(pool, _element_cast);
        }
        return pool->add(cloned.release());
    }

private:
    // Invoked only by clone.
    CastArrayExpr(const CastArrayExpr& rhs) : Expr(rhs) {}

    Expr* _element_cast = nullptr;
};

// One VARIANT value per row, held as a borrowed view of the row's metadata and value. A row whose value has to be
// materialised (for example a shredded row read from typed columns) owns its VariantRowValue here, so the views stay
// valid for the whole cast call.
//
// This is the input of a nested VARIANT cast: an array element or a struct field is already a view of its parent row,
// and wrapping it into a VariantColumn would copy the parent row's metadata dictionary once per element and field.
class VariantRowInput {
public:
    size_t size() const { return _rows.size(); }
    bool empty() const { return _rows.empty(); }

    void reserve(size_t n) {
        _rows.reserve(n);
        _owned_rows.reserve(n);
        _rebuilt_begin.reserve(n);
        _rebuilt_count.reserve(n);
    }

    // A NULL row (or any row the caller marks NULL in its null bitmap): never dereferenced.
    void push_back_placeholder() {
        _rows.emplace_back();
        _rebuilt_begin.push_back(-1);
        _rebuilt_count.push_back(0);
    }

    void push_back(const VariantRowRef& row) {
        _rows.push_back(row);
        _rebuilt_begin.push_back(-1);
        _rebuilt_count.push_back(0);
    }

    // A rebuilt row kept whole: the cast needs the row's own value (an array it expands into element views), so the
    // row owns its buffer and `operator[]` exposes a view of it. This is not one of the field-slot rebuilt rows
    // below.
    void push_back_owned_row(VariantRowValue&& row) {
        _owned_rows.push_back(std::make_unique<VariantRowValue>(std::move(row)));
        _rows.push_back(_owned_rows.back()->as_ref());
        _rebuilt_begin.push_back(-1);
        _rebuilt_count.push_back(0);
    }

    // A row whose value had to be rebuilt from a shredded column. Only the `count` sub-values this cast needs
    // (selected struct fields or array elements) are owned here, so the full rebuilt row -- including fields the
    // cast does not read -- is released with the caller's buffer. A missing sub-value stays empty.
    void push_back_rebuilt(size_t count) {
        _rows.emplace_back();
        _rebuilt_begin.push_back(static_cast<int32_t>(_rebuilt_values.size()));
        _rebuilt_count.push_back(static_cast<uint32_t>(count));
        _rebuilt_values.resize(_rebuilt_values.size() + count);
    }

    bool is_rebuilt(size_t row) const { return _rebuilt_begin[row] >= 0; }

    size_t rebuilt_size(size_t row) const { return _rebuilt_count[row]; }

    // NULL when the rebuilt row does not have this sub-value.
    const VariantRowValue* rebuilt_value(size_t row, size_t slot) const {
        const auto& value = _rebuilt_values[_rebuilt_begin[row] + slot];
        return value.has_value() ? &value.value() : nullptr;
    }

    void set_rebuilt_value(size_t row, size_t slot, VariantRowValue&& value) {
        _rebuilt_values[_rebuilt_begin[row] + slot] = std::move(value);
    }

    const VariantRowRef& operator[](size_t row) const { return _rows[row]; }

private:
    std::vector<VariantRowRef> _rows;
    // Stable: unique_ptr keeps an owned whole row in place when the vector grows.
    std::vector<std::unique_ptr<VariantRowValue>> _owned_rows;
    // Per row: the base slot of its owned sub-values in _rebuilt_values, or -1 for a borrowed row.
    std::vector<int32_t> _rebuilt_begin;
    std::vector<uint32_t> _rebuilt_count;
    std::vector<std::optional<VariantRowValue>> _rebuilt_values;
};

// Expression to cast VARIANT type to ARRAY<ANY>
class CastVariantToArray final : public Expr {
public:
    CastVariantToArray(const TExprNode& node, Expr* cast_element, TypeDescriptor type_desc)
            : Expr(node), _cast_elements_expr(cast_element), _expected_type_desc(std::move(type_desc)) {}
    ~CastVariantToArray() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* input_chunk) override;

    // Casts one VARIANT view per row into the array type. `row_nulls` marks the rows that must come out NULL and is
    // the same size as `rows`. Used by a parent VARIANT cast to read nested values without materialising a
    // VariantColumn for them.
    StatusOr<ColumnPtr> evaluate_from_rows(ExprContext* context, const VariantRowInput& rows,
                                           const NullColumn& row_nulls);

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastVariantToArray>(new CastVariantToArray(*this));
        if (_cast_elements_expr != nullptr) {
            cloned->_cast_elements_expr = Expr::copy(pool, _cast_elements_expr);
        }
        return pool->add(cloned.release());
    }

private:
    // Invoked only by clone.
    CastVariantToArray(const CastVariantToArray& rhs) : Expr(rhs), _expected_type_desc(rhs._expected_type_desc) {}

    Expr* _cast_elements_expr = nullptr;
    TypeDescriptor _expected_type_desc;
};

// Expression to cast VARIANT type to MAP<VARCHAR, ANY>
class CastVariantToMap final : public Expr {
public:
    CastVariantToMap(const TExprNode& node, Expr* key_cast_expr, Expr* value_cast_expr)
            : Expr(node), _key_cast_expr(key_cast_expr), _value_cast_expr(value_cast_expr) {}

    CastVariantToMap(const CastVariantToMap& rhs) : Expr(rhs) {}

    ~CastVariantToMap() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override { return pool->add(new CastVariantToMap(*this)); }

private:
    // If MAP key is TYPE_VARIANT means no need to cast, the expr is nullptr
    Expr* _key_cast_expr;
    // If MAP value is TYPE_VARIANT means no need to cast, the expr is nullptr
    Expr* _value_cast_expr;

    bool keys_need_cast() const { return _key_cast_expr != nullptr; }
    bool values_need_cast() const { return _value_cast_expr != nullptr; }
};

// Expression to cast VARIANT type to STRUCT<ANY>
class CastVariantToStruct final : public Expr {
public:
    CastVariantToStruct(const TExprNode& node, std::vector<Expr*> field_casts, bool allow_throw_exception)
            : Expr(node), _field_casts(std::move(field_casts)), _allow_throw_exception(allow_throw_exception) {
        _variant_paths.reserve(_type.field_names.size());
        for (const auto& field_name : _type.field_names) {
            // Each struct field maps directly to a top-level object key of the variant.
            // Build the path segment straight from the field name instead of formatting it
            // into a "$.<name>" string and re-parsing it. Re-parsing rejects field names
            // that are not "simple keys" (anything outside [a-zA-Z0-9_], e.g. a leading
            // '$' or an embedded '.'), even though such names are perfectly valid object
            // keys, e.g. STRUCT<`$currency` STRING>.
            _variant_paths.emplace_back(std::vector<VariantSegment>{VariantSegment::make_object(field_name)});
        }
    }

    ~CastVariantToStruct() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* input_chunk) override;

    // Casts one VARIANT view per row into the struct type. `row_nulls` marks the rows that must come out NULL and is
    // the same size as `rows`. `nullable_output` forces a nullable result even when no row of this batch is NULL
    // (the type-level nullability of a parent cast). Used by a parent VARIANT cast to read nested values without
    // materialising a VariantColumn for them.
    StatusOr<ColumnPtr> evaluate_from_rows(ExprContext* context, const VariantRowInput& rows,
                                           const NullColumn& row_nulls, bool nullable_output);

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastVariantToStruct>(new CastVariantToStruct(*this));
        cloned->_field_casts.reserve(_field_casts.size());
        for (int i = 0; i < _field_casts.size(); ++i) {
            if (_field_casts[i] != nullptr) {
                cloned->_field_casts.emplace_back(Expr::copy(pool, _field_casts[i]));
            }
        }
        return pool->add(cloned.release());
    }

private:
    // Invoked only by clone.
    CastVariantToStruct(const CastVariantToStruct& rhs)
            : Expr(rhs), _variant_paths(rhs._variant_paths), _allow_throw_exception(rhs._allow_throw_exception) {}

    std::vector<Expr*> _field_casts;
    std::vector<VariantPath> _variant_paths;
    bool _allow_throw_exception;
};

// Expression to cast SQL types to VARIANT
class CastToVariantExpr final : public Expr {
public:
    CastToVariantExpr(const TExprNode& node, TypeDescriptor from_type, bool allow_throw_exception)
            : Expr(node), _from_type(std::move(from_type)), _allow_throw_exception(allow_throw_exception) {}

    ~CastToVariantExpr() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override { return pool->add(new CastToVariantExpr(*this)); }

private:
    // Invoked only by clone.
    CastToVariantExpr(const CastToVariantExpr& rhs) = default;

    TypeDescriptor _from_type;
    bool _allow_throw_exception;
};

// cast one MAP to another MAP.
// For example.
//   cast MAP<tinyint, tinyint> to MAP<int, int>
// TODO(alvin): function is enough, but now all cast operations are implemented in Expr.
//  Need to refactor these Expressions as Functions
class CastMapExpr final : public Expr {
public:
    CastMapExpr(const TExprNode& node, Expr* key_cast, Expr* value_cast)
            : Expr(node), _key_cast(key_cast), _value_cast(value_cast) {}

    ~CastMapExpr() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastMapExpr>(new CastMapExpr(*this));
        if (_key_cast != nullptr) {
            cloned->_key_cast = Expr::copy(pool, _key_cast);
        }
        if (_value_cast != nullptr) {
            cloned->_value_cast = Expr::copy(pool, _value_cast);
        }
        return pool->add(cloned.release());
    }

private:
    // Invoked only by clone.
    CastMapExpr(const CastMapExpr& rhs) : Expr(rhs) {}

    Expr* _key_cast = nullptr;
    Expr* _value_cast = nullptr;
};

// cast one STRUCT to another STRUCT.
// For example.
//   cast STRUCT<tinyint, tinyint> to STRUCT<int, int>
class CastStructExpr final : public Expr {
public:
    CastStructExpr(const TExprNode& node, std::vector<Expr*> field_casts, std::vector<int> source_field_indices)
            : Expr(node),
              _field_casts(std::move(field_casts)),
              _source_field_indices(std::move(source_field_indices)) {}

    ~CastStructExpr() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override {
        auto cloned = std::unique_ptr<CastStructExpr>(new CastStructExpr(*this));
        cloned->_field_casts.reserve(_field_casts.size());
        for (int i = 0; i < _field_casts.size(); ++i) {
            if (_field_casts[i] != nullptr) {
                cloned->_field_casts.emplace_back(Expr::copy(pool, _field_casts[i]));
            } else {
                cloned->_field_casts.emplace_back(nullptr);
            }
        }
        cloned->_source_field_indices = _source_field_indices;
        return pool->add(cloned.release());
    }

    const std::vector<int>& source_field_indices() const { return _source_field_indices; }

private:
    // Invoked only by clone.
    CastStructExpr(const CastStructExpr& rhs) : Expr(rhs) {}

    std::vector<Expr*> _field_casts;
    // Maps target field index -> source field index.
    // Used to handle STRUCT fields reordering when field names match but order differs.
    std::vector<int> _source_field_indices;
};

// cast NULL OR Boolean to ComplexType
// For example.
//  cast map{1: NULL} to map<int, ARRAY<int>>
class MustNullExpr final : public Expr {
public:
    MustNullExpr(const TExprNode& node) : Expr(node) {}

    MustNullExpr(const MustNullExpr& rhs) = default;

    ~MustNullExpr() override = default;

    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override;

    Expr* clone(ObjectPool* pool) const override { return pool->add(new MustNullExpr(*this)); }
};

/**
 * Cast other type to string without float, double, string
 */
struct CastToString {
    template <typename Type, typename ResultType>
    static std::string apply(const Type& v) {
        if constexpr (IsTemporal<Type>() || IsDecimal<Type>) {
            // DateValue, TimestampValue, DecimalV2
            return v.to_string();
        } else if constexpr (IsInt128<Type>) {
            // int128_t
            return int128_to_string(v);
        } else if constexpr (IsInt256<Type>) {
            // int256_t
            return v.to_string();
        } else {
            // int8_t ~ int64_t, boolean
            return SimpleItoa(v);
        }
    }

    template <typename Type>
    static bool constexpr extend_type() {
        return (IsTemporal<Type>() || IsDecimal<Type> || IsInt128<Type>);
    }
};

StatusOr<ColumnPtr> cast_nested_to_json(const ColumnPtr& column, bool allow_throw_exception);

StatusOr<std::string> cast_type_to_json_str(const ColumnPtr& column, int idx, bool unindexed_struct = false);

} // namespace starrocks
