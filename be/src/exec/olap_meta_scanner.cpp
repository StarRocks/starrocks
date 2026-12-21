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

#include "exec/olap_meta_scanner.h"

#include <memory>

#include "exec/olap_meta_scan_node.h"
#include "runtime/runtime_state.h"
#include "storage/extends_column_utils.h"
#include "storage/metadata_util.h"
#include "storage/storage_engine.h"
#include "storage/tablet.h"
#include "storage/tablet_manager.h"
#include "storage/virtual_column_utils.h"

namespace starrocks {

OlapMetaScanner::OlapMetaScanner(OlapMetaScanNode* parent) : _parent(parent) {}

Status OlapMetaScanner::init(RuntimeState* runtime_state, const MetaScannerParams& params) {
    _runtime_state = runtime_state;
    RETURN_IF_ERROR(_get_tablet(params.scan_range));
    RETURN_IF_ERROR(_init_meta_reader_params());
    _reader = std::make_shared<OlapMetaReader>();

    if (_reader == nullptr) {
        return Status::InternalError("Failed to allocate meta reader.");
    }

    RETURN_IF_ERROR(_reader->init(_reader_params));
    return Status::OK();
}

Status OlapMetaScanner::_init_meta_reader_params() {
    _reader_params.tablet_id = _tablet->tablet_id();
    _reader_params.tablet = _tablet;
    _reader_params.version = Version(0, _version);
    _reader_params.runtime_state = _runtime_state;
    _reader_params.chunk_size = _runtime_state->chunk_size();
    _reader_params.id_to_names = &_parent->_meta_scan_node.id_to_names;
    _reader_params.low_card_threshold = _parent->_meta_scan_node.__isset.low_cardinality_threshold
                                                ? _parent->_meta_scan_node.low_cardinality_threshold
                                                : DICT_DECODE_MAX_SIZE;
    int64_t schema_id = -1;
    if (_parent->_meta_scan_node.__isset.schema_key) {
        schema_id = _parent->_meta_scan_node.schema_key.schema_id;
    } else if (_parent->_meta_scan_node.__isset.schema_id) {
        schema_id = _parent->_meta_scan_node.schema_id;
    }
    if (schema_id > 0 && schema_id == _tablet->tablet_schema()->id()) {
        _reader_params.tablet_schema = _tablet->tablet_schema();
    }

    if (_reader_params.tablet_schema == nullptr) {
        if (_parent->_meta_scan_node.__isset.columns && !_parent->_meta_scan_node.columns.empty() &&
            (_parent->_meta_scan_node.columns[0].col_unique_id >= 0)) {
            auto columns_copy = _parent->_meta_scan_node.columns;
            Status preprocess_status = preprocess_default_expr_for_tcolumns(columns_copy);
            if (!preprocess_status.ok()) {
                LOG(WARNING) << "Failed to preprocess default_expr in OlapMetaScanner: "
                             << preprocess_status.to_string();
            }

            ASSIGN_OR_RETURN(_reader_params.tablet_schema, TabletSchema::copy(*_tablet->tablet_schema(), columns_copy));
        } else {
            _reader_params.tablet_schema = _tablet->tablet_schema();
        }
    }

    if (_parent->_meta_scan_node.__isset.column_access_paths && !_parent->_column_access_paths.empty()) {
        _reader_params.column_access_paths = &_parent->_column_access_paths;
    }
    // add the extended column access paths into tablet_schema
    {
        TabletSchemaSPtr tmp_schema = TabletSchema::copy(*_reader_params.tablet_schema);
        int field_number = starrocks::next_uniq_id(_parent->_meta_scan_node);
        for (auto& path : _parent->_column_access_paths) {
            // Only JSONV2 extended paths become synthetic tablet columns here, and they are always
            // linear (one subfield per path). Non-extended paths (e.g. cbo_prune_subfield's merged
            // multi-child subfield tree) are consumed by the reader's leaf iterator, not the schema;
            // linear_path() below assumes a single-child chain and crashes on a multi-child tree.
            // Skip them, consistent with extend_schema_by_access_paths().
            if (!path->is_extended()) {
                continue;
            }
            int root_column_index = tmp_schema->field_index(path->path());
            RETURN_IF(root_column_index < 0, Status::RuntimeError("unknown access path: " + path->path()));

            TabletColumn column;
            column.set_name(path->linear_path());
            column.set_unique_id(++field_number);
            column.set_type(path->value_type().type);
            column.set_length(path->value_type().len);
            column.set_is_nullable(true);
            const auto& root_column = tmp_schema->column(static_cast<size_t>(root_column_index));
            column.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), root_column.unique_id()));

            // Same as the scan path (extend_schema_by_access_paths / LakeDataSource): inherit the
            // root JSON column's default value. Segments written before the JSON column was added
            // serve the subfield from a DefaultValueColumnIterator; without the default that
            // iterator reports only_nulls() and dictionary collection skips those rows, so the
            // global dictionary would miss the default value the scan actually returns.
            inherit_default_value_from_json(&column, root_column, path.get());

            tmp_schema->append_column(column);
            VLOG(2) << "extend the tablet-schema: " << column.debug_string();
        }
        _reader_params.tablet_schema = tmp_schema;
    }

    ASSIGN_OR_RETURN(_reader_params.tablet_schema, extend_schema_by_virtual_columns(_reader_params.tablet_schema));
    _reader_params.desc_tbl = &_parent->_desc_tbl;

    VLOG(2) << "init_meta_reader schema: " << _reader_params.tablet_schema->debug_string();

    return Status::OK();
}

Status OlapMetaScanner::get_chunk(RuntimeState* state, ChunkPtr* chunk) {
    if (state->is_cancelled()) {
        return Status::Cancelled("canceled state");
    }

    if (!_is_open) {
        return Status::InternalError("OlapMetaScanner Not open.");
    }
    return _reader->do_get_next(chunk);
}

Status OlapMetaScanner::open(RuntimeState* state) {
    DCHECK(!_is_closed);
    if (!_is_open) {
        _is_open = true;
        RETURN_IF_ERROR(_reader->open());
    }
    return Status::OK();
}

void OlapMetaScanner::close(RuntimeState* state) {
    if (_is_closed) {
        return;
    }
    _tablet.reset();
    _reader.reset();
    _is_closed = true;
}

bool OlapMetaScanner::has_more() {
    return _reader->has_more();
}

Status OlapMetaScanner::_get_tablet(const TInternalScanRange* scan_range) {
    TTabletId tablet_id = scan_range->tablet_id;
    SchemaHash schema_hash = strtoul(scan_range->schema_hash.c_str(), nullptr, 10);
    _version = strtoul(scan_range->version.c_str(), nullptr, 10);

    std::string err;
    _tablet = StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id, true, &err);
    if (!_tablet) {
        std::stringstream ss;
        ss << "failed to get tablet. tablet_id=" << tablet_id << ", with schema_hash=" << schema_hash
           << ", reason=" << err;
        LOG(WARNING) << ss.str();
        return Status::InternalError(ss.str());
    }
    return Status::OK();
}

} // namespace starrocks
