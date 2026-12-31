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

#include "storage/rowset/struct_column_iterator.h"

#include <unordered_map>

#include "column/column_access_path.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/common.h"
#include "storage/rowset/scalar_column_iterator.h"

namespace starrocks {

class StructColumnIterator final : public ColumnIterator {
public:
    StructColumnIterator(ColumnReader* _reader, std::unique_ptr<ColumnIterator> null_iter,
                         std::vector<std::unique_ptr<ColumnIterator>> field_iters, const ColumnAccessPath* path);

    ~StructColumnIterator() override = default;

    Status init(const ColumnIteratorOptions& opts) override;

    Status next_batch(size_t* n, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    Status seek_to_first() override;

    Status seek_to_ordinal(ordinal_t ord) override;

    ordinal_t get_current_ordinal() const override { return _current_ordinal; }

    ordinal_t num_rows() const override { return _access_iters[0]->num_rows(); }

    Status fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values) override;

    Status next_batch(size_t* n, Column* dst, ColumnAccessPath* path) override;

    Status next_batch(const SparseRange<>& range, Column* dst, ColumnAccessPath* path) override;

    Status fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values, ColumnAccessPath* path) override;

    Status fetch_subfield_by_rowid(const rowid_t* rowids, size_t size, Column* values) override;

    ColumnReader* get_column_reader() override { return _reader; }

    StatusOr<std::vector<std::pair<int64_t, int64_t>>> get_io_range_vec(const SparseRange<>& range,
                                                                        Column* dst) override;

    std::string name() const override { return "StructColumnIterator"; }

private:
    ColumnReader* _reader;

    std::unique_ptr<ColumnIterator> _null_iter;
    std::vector<std::unique_ptr<ColumnIterator>> _field_iters;
    const ColumnAccessPath* _path;

    // prune subfield by path
    std::vector<ColumnIterator*> _access_iters;
    std::unordered_map<int, int> _access_index_map;
    ordinal_t _current_ordinal = 0;
};

StatusOr<std::unique_ptr<ColumnIterator>> create_struct_iter(ColumnReader* _reader,
                                                             std::unique_ptr<ColumnIterator> null_iter,
                                                             std::vector<std::unique_ptr<ColumnIterator>> field_iters,
                                                             const ColumnAccessPath* path) {
    return std::make_unique<StructColumnIterator>(_reader, std::move(null_iter), std::move(field_iters),
                                                  std::move(path));
}

StructColumnIterator::StructColumnIterator(ColumnReader* reader, std::unique_ptr<ColumnIterator> null_iter,
                                           std::vector<std::unique_ptr<ColumnIterator>> field_iters,
                                           const ColumnAccessPath* path)
        : _reader(reader), _null_iter(std::move(null_iter)), _field_iters(std::move(field_iters)), _path(path) {}

Status StructColumnIterator::init(const ColumnIteratorOptions& opts) {
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->init(opts));
    }

    for (auto& iter : _field_iters) {
        RETURN_IF_ERROR(iter->init(opts));
    }

    if (_path != nullptr && !_path->children().empty()) {
        std::vector<ColumnAccessPath*> child_paths(_field_iters.size(), nullptr);
        for (const auto& child : _path->children()) {
            child_paths[child->index()] = child.get();
        }

        for (int i = 0; i < _field_iters.size(); ++i) {
            if (child_paths[i] != nullptr) {
                _access_index_map[i] = _access_iters.size();
                _access_iters.push_back(_field_iters[i].get());
            }
        }
    } else {
        for (int i = 0; i < _field_iters.size(); ++i) {
            _access_index_map[i] = _access_iters.size();
            _access_iters.push_back(_field_iters[i].get());
        }
    }

    return Status::OK();
}

Status StructColumnIterator::next_batch(size_t* n, Column* dst) {
    StructColumn* struct_column = nullptr;
    NullColumn* null_column = nullptr;
    if (dst->is_nullable()) {
        auto* nullable_column = down_cast<NullableColumn*>(dst);

        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
        null_column = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());
    } else {
        struct_column = down_cast<StructColumn*>(dst);
    }

    // 1. Read null column
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->next_batch(n, null_column));
        down_cast<NullableColumn*>(dst)->update_has_null();
    }

    DCHECK_EQ(struct_column->fields_size(), _access_iters.size());
    for (int i = 0; i < _access_iters.size(); ++i) {
        auto num_to_read = *n;
        auto& field_column = struct_column->get_column_by_idx(i);
        RETURN_IF_ERROR(_access_iters[i]->next_batch(&num_to_read, field_column->as_mutable_raw_ptr()));
    }

    _current_ordinal = _access_iters[0]->get_current_ordinal();
    return Status::OK();
}

Status StructColumnIterator::next_batch(const SparseRange<>& range, Column* dst) {
    StructColumn* struct_column = nullptr;
    NullColumn* null_column = nullptr;
    if (dst->is_nullable()) {
        auto* nullable_column = down_cast<NullableColumn*>(dst);

        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
        null_column = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());
    } else {
        struct_column = down_cast<StructColumn*>(dst);
    }
    // Read null column
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->next_batch(range, null_column));
        down_cast<NullableColumn*>(dst)->update_has_null();
    }

    DCHECK_EQ(struct_column->fields_size(), _access_iters.size());
    // Read all fields
    for (int i = 0; i < _access_iters.size(); ++i) {
        auto* field_column = struct_column->field_column_raw_ptr(i);
        RETURN_IF_ERROR(_access_iters[i]->next_batch(range, field_column));
    }

    _current_ordinal = _access_iters[0]->get_current_ordinal();
    return Status::OK();
}

StatusOr<std::vector<std::pair<int64_t, int64_t>>> StructColumnIterator::get_io_range_vec(const SparseRange<>& range,
                                                                                          Column* dst) {
    std::vector<std::pair<int64_t, int64_t>> res;
    if (_null_iter != nullptr) {
        ASSIGN_OR_RETURN(auto vec, _null_iter->get_io_range_vec(range, dst));
        res.insert(res.end(), vec.begin(), vec.end());
    }

    // `dst` is nullptr when the ranges are collected for IO coalescing: the field iterators get nullptr too.
    if (dst == nullptr) {
        for (auto* iter : _access_iters) {
            ASSIGN_OR_RETURN(auto vec, iter->get_io_range_vec(range, nullptr));
            res.insert(res.end(), vec.begin(), vec.end());
        }
        return res;
    }

    StructColumn* struct_column = nullptr;
    if (dst->is_nullable()) {
        struct_column = down_cast<StructColumn*>(down_cast<NullableColumn*>(dst)->data_column_raw_ptr());
    } else {
        struct_column = down_cast<StructColumn*>(dst);
    }

    // Each field iterator has to get its own field column: a nested complex iterator unpacks its `dst` and checks
    // its nullability against the field's on-disk null flag.
    const size_t num_fields = struct_column->fields_size();
    if (num_fields == _access_iters.size()) {
        // The usual layout: `dst` has only the accessed fields, in order.
        for (size_t i = 0; i < _access_iters.size(); i++) {
            ASSIGN_OR_RETURN(auto vec,
                             _access_iters[i]->get_io_range_vec(range, struct_column->field_column_raw_ptr(i)));
            res.insert(res.end(), vec.begin(), vec.end());
        }
    } else if (num_fields == _field_iters.size()) {
        // `dst` has every field of the struct while only some are accessed.
        for (int field_idx = 0; field_idx < static_cast<int>(num_fields); field_idx++) {
            auto it = _access_index_map.find(field_idx);
            if (it == _access_index_map.end()) {
                continue;
            }
            ASSIGN_OR_RETURN(auto vec, _access_iters[it->second]->get_io_range_vec(
                                               range, struct_column->field_column_raw_ptr(field_idx)));
            res.insert(res.end(), vec.begin(), vec.end());
        }
    } else {
        return Status::InternalError(
                fmt::format("struct column has {} fields, but the struct has {} fields of which {} "
                            "are accessed",
                            num_fields, _field_iters.size(), _access_iters.size()));
    }
    return res;
}

Status StructColumnIterator::fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values) {
    StructColumn* struct_column = nullptr;
    NullColumn* null_column = nullptr;
    // 1. Read null column
    if (_null_iter != nullptr) {
        auto* nullable_column = down_cast<NullableColumn*>(values);
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
        null_column = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());
        RETURN_IF_ERROR(_null_iter->fetch_values_by_rowid(rowids, size, null_column));
        nullable_column->update_has_null();
    } else {
        struct_column = down_cast<StructColumn*>(values);
    }

    DCHECK_EQ(struct_column->fields_size(), _access_iters.size());
    // read all fields
    for (int i = 0; i < _access_iters.size(); ++i) {
        auto* field_column = struct_column->field_column_raw_ptr(i);
        RETURN_IF_ERROR(_access_iters[i]->fetch_values_by_rowid(rowids, size, field_column));
    }

    _current_ordinal = _access_iters[0]->get_current_ordinal();
    return Status::OK();
}

Status StructColumnIterator::seek_to_first() {
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->seek_to_first());
    }
    for (auto& iter : _access_iters) {
        RETURN_IF_ERROR(iter->seek_to_first());
    }
    _current_ordinal = _access_iters[0]->get_current_ordinal();
    return Status::OK();
}

Status StructColumnIterator::seek_to_ordinal(ordinal_t ord) {
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->seek_to_ordinal(ord));
    }
    for (auto& iter : _access_iters) {
        RETURN_IF_ERROR(iter->seek_to_ordinal(ord));
    }
    _current_ordinal = _access_iters[0]->get_current_ordinal();
    return Status::OK();
}

// Makes the subfield |idx|, which the predicate does not read, a constant placeholder of |size| rows.
// fetch_subfield_by_rowid() replaces it with the real values.
static void set_placeholder(StructColumn* struct_column, int idx, size_t size) {
    auto& field_column = struct_column->get_column_by_idx(idx);
    if (!field_column->is_constant()) {
        field_column->as_mutable_raw_ptr()->append_default(1);
        field_column = ConstColumn::create(std::move(field_column), 1);
    }
    field_column->as_mutable_raw_ptr()->resize(size);
}

Status StructColumnIterator::next_batch(size_t* n, Column* dst, ColumnAccessPath* path) {
    if (path == nullptr || path->children().empty()) {
        return next_batch(n, dst);
    }

    // 1. init predicate access path
    std::vector<uint8_t> predicate_access_flags;
    std::vector<ColumnAccessPath*> predicate_child_paths;
    predicate_access_flags.resize(_access_iters.size(), 0);
    predicate_child_paths.resize(_access_iters.size(), nullptr);
    for (const auto& child : path->children()) {
        auto index = _access_index_map[child->index()];
        predicate_access_flags[index] = 1;
        predicate_child_paths[index] = child.get();
    }

    StructColumn* struct_column = nullptr;
    NullColumn* null_column = nullptr;
    if (dst->is_nullable()) {
        auto* nullable_column = down_cast<NullableColumn*>(dst);
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
        null_column = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());
    } else {
        struct_column = down_cast<StructColumn*>(dst);
    }

    // 2. Read null column
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->next_batch(n, null_column));
        down_cast<NullableColumn*>(dst)->update_has_null();
    }

    DCHECK_EQ(struct_column->fields_size(), _access_iters.size());
    // 3. Read fields
    size_t row_count = 0;
    for (int i = 0; i < _access_iters.size(); ++i) {
        if (predicate_access_flags[i]) {
            auto num_to_read = *n;
            auto& field_column = struct_column->get_column_by_idx(i);
            RETURN_IF_ERROR(_access_iters[i]->next_batch(&num_to_read, field_column->as_mutable_raw_ptr(),
                                                         predicate_child_paths[i]));
            row_count = field_column->size();
            _current_ordinal = _access_iters[i]->get_current_ordinal();
        }
    }

    for (int i = 0; i < _access_iters.size(); ++i) {
        if (!predicate_access_flags[i]) {
            set_placeholder(struct_column, i, row_count);
        }
    }
    return Status::OK();
}

Status StructColumnIterator::next_batch(const SparseRange<>& range, Column* dst, ColumnAccessPath* path) {
    if (path == nullptr || path->children().empty()) {
        return next_batch(range, dst);
    }

    std::vector<uint8_t> predicate_access_flags;
    std::vector<ColumnAccessPath*> predicate_child_paths;

    predicate_access_flags.resize(_access_iters.size(), 0);
    predicate_child_paths.resize(_access_iters.size(), nullptr);
    for (const auto& child : path->children()) {
        auto index = _access_index_map[child->index()];
        predicate_access_flags[index] = 1;
        predicate_child_paths[index] = child.get();
    }

    StructColumn* struct_column = nullptr;
    NullColumn* null_column = nullptr;
    if (dst->is_nullable()) {
        auto* nullable_column = down_cast<NullableColumn*>(dst);

        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
        null_column = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());
    } else {
        struct_column = down_cast<StructColumn*>(dst);
    }
    // Read null column
    if (_null_iter != nullptr) {
        RETURN_IF_ERROR(_null_iter->next_batch(range, null_column));
        down_cast<NullableColumn*>(dst)->update_has_null();
    }
    // Read all fields
    size_t row_count = 0;
    for (int i = 0; i < _access_iters.size(); ++i) {
        if (!predicate_access_flags[i]) {
            continue;
        }
        auto& field_column = struct_column->get_column_by_idx(i);
        RETURN_IF_ERROR(
                _access_iters[i]->next_batch(range, field_column->as_mutable_raw_ptr(), predicate_child_paths[i]));
        row_count = field_column->size();
        _current_ordinal = _access_iters[i]->get_current_ordinal();
    }

    for (int i = 0; i < _access_iters.size(); ++i) {
        if (!predicate_access_flags[i]) {
            set_placeholder(struct_column, i, row_count);
        }
    }
    return Status::OK();
}

Status StructColumnIterator::fetch_values_by_rowid(const rowid_t* rowids, size_t size, Column* values,
                                                   ColumnAccessPath* path) {
    if (path == nullptr || path->children().empty()) {
        return fetch_values_by_rowid(rowids, size, values);
    }

    std::vector<ColumnAccessPath*> predicate_child_paths(_access_iters.size(), nullptr);
    for (const auto& child : path->children()) {
        predicate_child_paths[_access_index_map[child->index()]] = child.get();
    }

    StructColumn* struct_column = nullptr;
    if (_null_iter != nullptr) {
        auto* nullable_column = down_cast<NullableColumn*>(values);
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
        auto* null_column = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());
        RETURN_IF_ERROR(_null_iter->fetch_values_by_rowid(rowids, size, null_column));
        nullable_column->update_has_null();
    } else {
        struct_column = down_cast<StructColumn*>(values);
    }

    DCHECK_EQ(struct_column->fields_size(), _access_iters.size());
    size_t row_count = 0;
    for (int i = 0; i < _access_iters.size(); ++i) {
        if (predicate_child_paths[i] != nullptr) {
            auto* field_column = struct_column->field_column_raw_ptr(i);
            RETURN_IF_ERROR(
                    _access_iters[i]->fetch_values_by_rowid(rowids, size, field_column, predicate_child_paths[i]));
            row_count = field_column->size();
            _current_ordinal = _access_iters[i]->get_current_ordinal();
        }
    }

    for (int i = 0; i < _access_iters.size(); ++i) {
        if (predicate_child_paths[i] == nullptr) {
            set_placeholder(struct_column, i, row_count);
        }
    }
    return Status::OK();
}

Status StructColumnIterator::fetch_subfield_by_rowid(const rowid_t* rowids, size_t size, Column* values) {
    StructColumn* struct_column = nullptr;
    // 1. null column was readed
    if (_null_iter != nullptr) {
        auto* nullable_column = down_cast<NullableColumn*>(values);
        struct_column = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());
    } else {
        struct_column = down_cast<StructColumn*>(values);
    }

    DCHECK_EQ(struct_column->fields_size(), _access_iters.size());
    // read all fields
    for (int i = 0; i < _access_iters.size(); ++i) {
        auto& field = struct_column->get_column_by_idx(i);
        if (field->is_constant()) {
            // doesn't meterialized
            field = down_cast<ConstColumn*>(field->as_mutable_raw_ptr())->data_column();
            field->as_mutable_raw_ptr()->resize_uninitialized(0);
            RETURN_IF_ERROR(_access_iters[i]->fetch_values_by_rowid(rowids, size, field->as_mutable_raw_ptr()));
        } else {
            // handle nested struct
            // structA -> structB -> e (meterialized)
            //                    -> f (un-meterialized)
            RETURN_IF_ERROR(_access_iters[i]->fetch_subfield_by_rowid(rowids, size, field->as_mutable_raw_ptr()));
        }
    }
    _current_ordinal = _access_iters[0]->get_current_ordinal();
    return Status::OK();
}

} // namespace starrocks
