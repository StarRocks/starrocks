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

#include "formats/parquet/chunk_writer.h"

#include <fmt/format.h>
#include <parquet/file_writer.h>
#include <parquet/schema.h>

#include <algorithm>
#include <numeric>
#include <utility>

#include "base/time/timezone_utils.h"
#include "column/chunk.h"
#include "common/compiler_util.h"
#include "common/statusor.h"
#include "exprs/function_context.h"
#include "formats/parquet/column_chunk_writer.h"
#include "formats/parquet/level_builder.h"

namespace starrocks::parquet {

ChunkWriter::ChunkWriter(::parquet::RowGroupWriter* rg_writer, std::vector<TypeDescriptor> type_descs,
                         std::shared_ptr<::parquet::schema::GroupNode> schema,
                         std::function<StatusOr<ColumnPtr>(Chunk*, size_t)> eval_func, std::string timezone,
                         bool use_legacy_decimal_encoding, bool use_int96_timestamp_encoding)
        : _rg_writer(rg_writer),
          _type_descs(std::move(type_descs)),
          _schema(std::move(schema)),
          _eval_func(std::move(eval_func)),
          _timezone(std::move(timezone)),
          _use_legacy_decimal_encoding(use_legacy_decimal_encoding),
          _use_int96_timestamp_encoding(use_int96_timestamp_encoding) {
    int num_columns = rg_writer->num_columns();
    _estimated_buffered_bytes.resize(num_columns);
    std::fill(_estimated_buffered_bytes.begin(), _estimated_buffered_bytes.end(), 0);
}

ChunkWriter::~ChunkWriter() = default;

Status ChunkWriter::_ensure_initialized() {
    if (LIKELY(_initialized)) {
        return Status::OK();
    }
    cctz::time_zone ctz;
    if (!TimezoneUtils::find_cctz_time_zone(_timezone, ctz)) {
        return Status::InternalError(fmt::format("can not find cctz time zone {}", _timezone));
    }
    _level_builders.clear();
    _level_builders.reserve(_type_descs.size());
    _has_required_fields = false;
    for (size_t i = 0; i < _type_descs.size(); i++) {
        const auto& field = _schema->field(static_cast<int>(i));
        if (field->is_required()) {
            _has_required_fields = true;
        }
        _level_builders.push_back(std::make_unique<LevelBuilder>(
                _type_descs[i], field, ctz, _use_legacy_decimal_encoding, _use_int96_timestamp_encoding));
    }
    if (_has_required_fields) {
        _required_columns.resize(_type_descs.size());
    }
    _initialized = true;
    return Status::OK();
}

Status ChunkWriter::write(Chunk* chunk) {
    RETURN_IF_ERROR(_ensure_initialized());
    LevelBuilderContext ctx(chunk->num_rows());

    // Writes out all leaf parquet columns to the RowGroupWriter. Each leaf column is written fully before
    // the next column is written. Columns are written in DFS order.
    int leaf_column_idx = 0;

    auto write_leaf_column = [&](const LevelBuilderResult& result) {
        auto leaf_column_writer = ColumnChunkWriter(_rg_writer->column(leaf_column_idx));
        leaf_column_writer.write(result);
        _estimated_buffered_bytes[leaf_column_idx] = leaf_column_writer.estimated_buffered_value_bytes();
        ++leaf_column_idx;
    };

    // Check required fields before writing any column: writing is column-at-a-time, so failing
    // midway would leave earlier columns already appended to the row group. Only required
    // fields are evaluated up front; optional ones cannot fail this check and stay lazy so we
    // do not hold every evaluated column alive at once.
    if (_has_required_fields) {
        for (size_t i = 0; i < _type_descs.size(); i++) {
            const auto& field = _schema->field(static_cast<int>(i));
            if (!field->is_required()) {
                continue;
            }
            ASSIGN_OR_RETURN(_required_columns[i], _eval_func(chunk, i));
            if (_required_columns[i]->has_null()) {
                for (size_t j = 0; j <= i; j++) {
                    _required_columns[j].reset();
                }
                return Status::DataQualityError(fmt::format("NULL value in non-nullable column '{}'", field->name()));
            }
        }
    }

    for (size_t i = 0; i < _type_descs.size(); i++) {
        ColumnPtr col;
        if (_has_required_fields && _schema->field(static_cast<int>(i))->is_required()) {
            col = std::move(_required_columns[i]);
        } else {
            ASSIGN_OR_RETURN(col, _eval_func(chunk, i));
        }
        RETURN_IF_ERROR(_level_builders[i]->write(ctx, col, write_leaf_column));
    }

    return Status::OK();
}

void ChunkWriter::close() {
    _rg_writer->Close();
}

// The current row group written bytes = total_bytes_written + total_compressed_bytes + estimated_bytes.
// total_bytes_written: total bytes written by the page writer
// total_compressed_types: total bytes still compressed but not written
// estimated_bytes: estimated size of all column chunk uncompressed values that are not written to a page yet. it
// mainly includes value buffer size and repetition buffer size and definition buffer value for each column.
int64_t ChunkWriter::estimated_buffered_bytes() const {
    if (_rg_writer == nullptr) {
        return 0;
    }

    auto buffered_bytes =
            std::accumulate(_estimated_buffered_bytes.begin(), _estimated_buffered_bytes.end(), int64_t{0});
    return _rg_writer->total_compressed_bytes_written() + _rg_writer->total_compressed_bytes() + buffered_bytes;
}

} // namespace starrocks::parquet
