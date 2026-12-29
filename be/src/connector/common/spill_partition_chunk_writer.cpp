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

#include <algorithm>
#include <numeric>

#include "base/time/monotime.h"
#include "base/time/time.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/field.h"
#include "column/schema.h"
#include "common/config_exec_fwd.h"
#include "compute_env/load_spill/load_chunk_spiller.h"
#include "compute_env/load_spill/load_spill_block_manager.h"
#include "compute_env/load_spill/load_spill_block_merge_executor.h"
#include "connector/common/connector_sink_executor.h"
#include "connector/common/partition_chunk_writer.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_output_stream.h"
#include "fs/fs.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"
#include "types/type_info.h"

namespace starrocks::connector {
namespace {

FieldPtr build_field_from_type_desc(const TypeDescriptor& type_desc, std::string_view name, int32_t id, bool nullable) {
    // TIME has no storage type: build it as DOUBLE, its runtime column type; nested TIME comes through the sub-fields.
    TypeInfoPtr type_info = type_desc.type == TYPE_TIME ? get_type_info(TYPE_DOUBLE) : get_type_info(type_desc);
    DCHECK(type_info != nullptr);

    if (type_desc.children.empty()) {
        return std::make_shared<Field>(id, name, type_info, nullable);
    }

    Fields sub_fields;
    switch (type_desc.type) {
    case TYPE_ARRAY: {
        const TypeDescriptor& item_type = type_desc.children[0];
        sub_fields.push_back(build_field_from_type_desc(item_type, fmt::format("{}.item", name), id * 10 + 1, true));
        break;
    }
    case TYPE_MAP: {
        const TypeDescriptor& key_type = type_desc.children[0];
        const TypeDescriptor& value_type = type_desc.children[1];
        sub_fields.push_back(build_field_from_type_desc(key_type, fmt::format("{}.key", name), id * 10 + 1, true));
        sub_fields.push_back(build_field_from_type_desc(value_type, fmt::format("{}.value", name), id * 10 + 2, true));
        break;
    }
    case TYPE_STRUCT: {
        for (size_t i = 0; i < type_desc.children.size(); ++i) {
            const TypeDescriptor& child_type = type_desc.children[i];
            std::string child_name;
            if (i < type_desc.field_names.size()) {
                child_name = type_desc.field_names[i];
            } else {
                child_name = fmt::format("{}.field{}", name, i);
            }
            sub_fields.push_back(build_field_from_type_desc(child_type, child_name, id * 10 + 1 + i, true));
        }
        break;
    }
    default:
        break;
    }

    auto field = std::make_shared<Field>(id, name, type_info, nullable);
    for (auto& sub_field : sub_fields) {
        field->add_sub_field(*sub_field);
    }
    return field;
}

// Whether the merge chunk can hold the type; TIME is built as DOUBLE (see build_field_from_type_desc).
bool has_storage_type(const TypeDescriptor& type_desc) {
    if (type_desc.is_array_type() || type_desc.is_map_type() || type_desc.is_struct_type()) {
        return std::all_of(type_desc.children.begin(), type_desc.children.end(), has_storage_type);
    }
    if (type_desc.type == TYPE_TIME) {
        return true;
    }
    TypeInfoPtr type_info = get_type_info(type_desc);
    return type_info != nullptr && type_info->type() != TYPE_NONE;
}

FieldPtr build_field_from_slot_desc(const SlotDescriptor& slot) {
    return build_field_from_type_desc(slot.type(), slot.col_name(), slot.id(), slot.is_nullable());
}

} // namespace

Status SpillPartitionChunkWriterFactory::init() {
    // Once per sink: find a column the merge chunk cannot hold, so the writers neither sort nor spill it.
    if (_ctx->tuple_desc != nullptr) {
        for (const auto* slot : _ctx->tuple_desc->slots()) {
            if (!has_storage_type(slot->type())) {
                _ctx->unmergeable_slot = slot;
                break;
            }
        }
    }
    return _ctx->file_writer_factory->init();
}

SpillPartitionChunkWriter::SpillPartitionChunkWriter(std::string partition,
                                                     std::vector<int8_t> partition_field_null_list,
                                                     const std::shared_ptr<SpillPartitionChunkWriterContext>& ctx)
        : PartitionChunkWriter(std::move(partition), std::move(partition_field_null_list), ctx),
          _fs(ctx->fs),
          _state(ctx->state),
          _column_evaluators(ctx->column_evaluators),
          _sort_ordering(ctx->sort_ordering) {
    DCHECK(ctx->spill_executor != nullptr);
    DCHECK(_state != nullptr);
    _chunk_spill_token = ctx->spill_executor->create_token();
    auto* services = _state->query_execution_services();
    DCHECK(services != nullptr);
    DCHECK(services->runtime != nullptr);
    auto* executor = services == nullptr || services->runtime == nullptr
                             ? nullptr
                             : services->runtime->load_spill_block_merge_executor;
    CHECK(executor != nullptr) << "LoadSpillBlockMergeExecutor init failed";
    _block_merge_token = executor->create_token();
    _tuple_desc = ctx->tuple_desc;
    _unmergeable_slot = ctx->unmergeable_slot;
    _writer_id = generate_uuid();
    _spill_mode = _sort_ordering != nullptr;
}

SpillPartitionChunkWriter::~SpillPartitionChunkWriter() {
    if (_chunk_spill_token) {
        _chunk_spill_token->shutdown();
    }
    if (_block_merge_token) {
        _block_merge_token->shutdown();
    }
    if (_load_spill_block_mgr != nullptr) {
        (void)_load_spill_block_mgr->clear_parent_path();
    }
}

Status SpillPartitionChunkWriter::init() {
    // A sorted write needs the merge chunk. Fail here, not in the factory: a writer is created only when its
    // partition gets rows, so a statement that writes none (e.g. a MERGE that only deletes) still succeeds.
    if (_sort_ordering != nullptr && _unmergeable_slot != nullptr) {
        return Status::NotSupported(fmt::format(
                "writing a sorted table does not support column {} of type {} yet; set connector_sink_sort_scope "
                "to 'host' to sort the rows before the sink (by identity sort fields only), or to 'none' to write "
                "them unsorted",
                _unmergeable_slot->col_name(), _unmergeable_slot->type().debug_string()));
    }
    std::string root_location = _location_provider->root_location();
    auto* services = _state->query_execution_services();
    DCHECK(services != nullptr);
    DCHECK(services->runtime != nullptr);
    auto* spill_dir_mgr =
            services == nullptr || services->runtime == nullptr ? nullptr : services->runtime->spill_dir_mgr;
    _load_spill_block_mgr =
            std::make_unique<LoadSpillBlockManager>(_state->query_id(), _writer_id, root_location, _fs, spill_dir_mgr);
    RETURN_IF_ERROR(_load_spill_block_mgr->init());
    _load_chunk_spiller = std::make_unique<LoadChunkSpiller>(_load_spill_block_mgr.get(), _state->runtime_profile());
    RETURN_IF_ERROR(create_file_writer_if_needed());
    return Status::OK();
}

Status SpillPartitionChunkWriter::write(const ChunkPtr& chunk) {
    RETURN_IF_ERROR(create_file_writer_if_needed());
    if (!_spill_mode) {
        return _write_chunk(chunk.get());
    }

    _chunks.push_back(chunk);
    _chunk_bytes_usage += chunk->bytes_usage();
    if (!_base_chunk) {
        _base_chunk = _chunks.back();
    }

    int64_t max_flush_batch_size = _file_writer->get_flush_batch_size();
    if (_sort_ordering || max_flush_batch_size == 0) {
        max_flush_batch_size = _max_file_size;
    }
    if (_chunk_bytes_usage >= max_flush_batch_size) {
        return _flush_to_file();
    } else if (_mem_insufficent()) {
        return _spill();
    }
    return Status::OK();
}

Status SpillPartitionChunkWriter::flush() {
    RETURN_IF(!_file_writer, Status::OK());
    // Change to spill mode if memory is insufficent.
    if (!_spill_mode) {
        // Spilling needs the merge chunk: without it, keep committing files to release memory.
        _spill_mode = _unmergeable_slot == nullptr;
        return commit_file();
    }
    return _spill();
}

Status SpillPartitionChunkWriter::wait_flush() {
    // A spill that a shutdown dropped lost its chunks. Report it through the error handler, like the merge does, so
    // that the sink fails while finish() still runs and closes the output stream: returning the error here would
    // skip finish() and leave the driver waiting on a stream nobody closes.
    _handle_err(_chunk_spill_token->wait());
    return Status::OK();
}

Status SpillPartitionChunkWriter::finish() {
    // If no chunks have been spilled, flush data to remote file directly.
    if (_load_chunk_spiller->empty()) {
        VLOG(2) << "flush to remote directly when finish, query_id: " << print_id(_state->query_id())
                << ", writer_id: " << print_id(_writer_id);
        // Close the stream even after a flush error, and let the sink finish its other writers.
        _handle_err(_flush_to_file());
        _handle_err(commit_file());
        return Status::OK();
    }

    auto cb = [this](const Status& st) {
        LOG_IF(ERROR, !st.ok()) << "fail to merge spill blocks, query_id: " << print_id(_state->query_id())
                                << ", writer_id: " << print_id(_writer_id);
        // Currently, should always call commit_file; otherwise the output stream can't be closed.
        auto commit_st = commit_file();
        _handle_err(st);
        if (st.ok()) {
            _handle_err(commit_st);
        }
    };
    auto merge_task = std::make_shared<MergeBlockTask>([this] { return merge_blocks(); },
                                                       _state->instance_mem_tracker(), std::move(cb));
    return _block_merge_token->submit(merge_task);
}

const int64_t SpillPartitionChunkWriter::kWaitMilliseconds = 10;

bool SpillPartitionChunkWriter::is_finished() {
    auto spilled = _chunk_spill_token->wait_for(MonoDelta::FromMilliseconds(kWaitMilliseconds));
    if (!spilled.idle) {
        return false;
    }
    auto merged = _block_merge_token->wait_for(MonoDelta::FromMilliseconds(kWaitMilliseconds));
    if (!merged.idle) {
        return false;
    }
    // Both tokens are idle. Spill or merge tasks that a shutdown dropped lost their data; report it like the other
    // asynchronous failures.
    _handle_err(spilled.status);
    _handle_err(merged.status);
    return true;
}

Status SpillPartitionChunkWriter::merge_blocks() {
    SCOPED_TIMER(_sink_profile ? _sink_profile->merge_blocks_timer : nullptr);
    // Merging without the spill tasks a shutdown dropped would lose their chunks.
    RETURN_IF_ERROR(_chunk_spill_token->wait());
    auto write_func = [this](Chunk* chunk) { return _flush_chunk(chunk, false); };
    auto flush_func = [this]() {
        // Commit file after each merge function to ensure the data written to one file is ordered,
        // because data generated by different merge function may be unordered.
        if (_sort_ordering) {
            RETURN_IF_ERROR(commit_file());
        }
        return Status::OK();
    };
    Status st = _load_chunk_spiller->merge_write(_max_file_size, _max_file_size, _sort_ordering != nullptr,
                                                 false /* do_agg */, write_func, flush_func);
    VLOG(2) << "finish merge blocks, query_id: " << _state->query_id() << ", status: " << st.message();
    return st;
}

Status SpillPartitionChunkWriter::_sort() {
    SCOPED_TIMER(_sink_profile ? _sink_profile->sort_timer : nullptr);
    RETURN_IF(!_result_chunk, Status::OK());

    auto chunk = _result_chunk->clone_empty_with_schema(0);
    _result_chunk->swap_chunk(*chunk);
    SmallPermutation perm = create_small_permutation(static_cast<uint32_t>(chunk->num_rows()));
    Columns columns;
    for (auto sort_key_idx : _sort_ordering->sort_key_idxes) {
        columns.push_back(chunk->get_column_by_index(sort_key_idx));
    }

    RETURN_IF_ERROR(stable_sort_and_tie_columns(false, columns, _sort_ordering->sort_descs, &perm));
    std::vector<uint32_t> selective;
    permutate_to_selective(perm, &selective);
    _result_chunk->rolling_append_selective(*chunk, selective.data(), 0, chunk->num_rows());
    return Status::OK();
}

Status SpillPartitionChunkWriter::_spill() {
    RETURN_IF(_chunks.empty(), Status::OK());

    RETURN_IF_ERROR(_merge_chunks());
    if (_sort_ordering) {
        RETURN_IF_ERROR(_sort());
    }

    // Record the time when the async spill task is submitted. Note that the
    // corresponding timer below will measure the duration from this point
    // until the callback is executed, which includes both the actual spill
    // work and any queuing or scheduling delays in the thread pool.
    int64_t spill_start_ns = MonotonicNanos();
    RuntimeProfile::Counter* spill_timer = _sink_profile ? _sink_profile->spill_chunk_timer : nullptr;
    auto callback = [this, spill_start_ns, spill_timer](const ChunkPtr& chunk, const StatusOr<size_t>& res) {
        // Update spill timer with complete async execution time
        if (spill_timer) {
            COUNTER_UPDATE(spill_timer, MonotonicNanos() - spill_start_ns);
        }
        if (!res.ok()) {
            LOG(ERROR) << "fail to spill connector partition chunk sink, query_id: " << print_id(_state->query_id())
                       << ", writer_id: " << print_id(_writer_id) << ", status: " << res.status();
            _handle_err(res.status());
        } else {
            VLOG(3) << "spill chunk data, filename: " << out_stream()->filename() << ", size: " << chunk->bytes_usage()
                    << ", rows: " << chunk->num_rows() << ", partition: " << _partition
                    << ", writer_id: " << _writer_id;
        }
        _spilling_bytes_usage.fetch_sub(chunk->bytes_usage(), std::memory_order_relaxed);
    };
    auto spill_task = std::make_shared<ChunkSpillTask>(_load_chunk_spiller.get(), _result_chunk,
                                                       _state->instance_mem_tracker(), std::move(callback));
    RETURN_IF_ERROR(_chunk_spill_token->submit(spill_task));
    _spilling_bytes_usage.fetch_add(_result_chunk->bytes_usage(), std::memory_order_relaxed);
    if (_sink_profile) {
        COUNTER_SET(_sink_profile->spilling_bytes_usage_peak, _spilling_bytes_usage.load(std::memory_order_relaxed));
    }

    _chunk_bytes_usage = 0;
    _result_chunk.reset();
    return Status::OK();
}

Status SpillPartitionChunkWriter::_flush_to_file() {
    RETURN_IF(_chunks.empty(), Status::OK());

    if (!_sort_ordering) {
        for (auto& chunk : _chunks) {
            RETURN_IF_ERROR(_flush_chunk(chunk.get(), false));
        }
    } else {
        RETURN_IF_ERROR(_merge_chunks());
        RETURN_IF_ERROR(_sort());
        RETURN_IF_ERROR(_flush_chunk(_result_chunk.get(), true));
        RETURN_IF_ERROR(commit_file());
    }
    _chunks.clear();
    _chunk_bytes_usage = 0;

    return Status::OK();
};

Status SpillPartitionChunkWriter::_flush_chunk(Chunk* chunk, bool split) {
    if (chunk->get_slot_id_to_index_map().empty()) {
        auto& slot_map = _base_chunk->get_slot_id_to_index_map();
        for (auto& it : slot_map) {
            chunk->set_slot_id_to_index(it.first, _col_index_map[it.second]);
        }
    }

    if (!split) {
        return _write_chunk(chunk);
    }
    size_t chunk_size = config::vector_chunk_size;
    for (size_t offset = 0; offset < chunk->num_rows(); offset += chunk_size) {
        auto sub_chunk = chunk->clone_empty(chunk_size);
        // clone_empty() drops the slots unless there are as many as columns. The input of a MERGE has more.
        for (const auto& [slot_id, index] : chunk->get_slot_id_to_index_map()) {
            sub_chunk->set_slot_id_to_index(slot_id, index);
        }
        size_t num_rows = std::min(chunk_size, chunk->num_rows() - offset);
        sub_chunk->append(*chunk, offset, num_rows);
        RETURN_IF_ERROR(_write_chunk(sub_chunk.get()));
    }
    return Status::OK();
}

Status SpillPartitionChunkWriter::_write_chunk(Chunk* chunk) {
    if (!_sort_ordering && _file_writer->get_written_bytes() >= _max_file_size) {
        RETURN_IF_ERROR(commit_file());
    }
    RETURN_IF_ERROR(create_file_writer_if_needed());
    SCOPED_TIMER(_sink_profile ? _sink_profile->write_file_timer : nullptr);
    RETURN_IF_ERROR(_file_writer->write(chunk));
    return Status::OK();
}

Status SpillPartitionChunkWriter::_merge_chunks() {
    if (_chunks.empty()) {
        return Status::OK();
    }

    // Create a target chunk with schema to make it can use some
    // module functions of native table directly.
    size_t num_rows = std::accumulate(_chunks.begin(), _chunks.end(), 0,
                                      [](int sum, const ChunkPtr& chunk) { return sum + chunk->num_rows(); });
    _result_chunk = _create_schema_chunk(_chunks.front(), num_rows);

    std::unordered_map<const Column*, size_t> col_ptr_index_map;
    auto& columns = _chunks.front()->columns();
    for (size_t i = 0; i < columns.size(); ++i) {
        col_ptr_index_map[columns[i]->get_ptr()] = i;
    }
    for (auto& chunk : _chunks) {
        for (size_t i = 0; i < _result_chunk->num_columns(); ++i) {
            auto* dst_col = _result_chunk->get_column_raw_ptr_by_index(i);
            ColumnPtr src_col;
            if (_column_evaluators) {
                ASSIGN_OR_RETURN(src_col, (*_column_evaluators)[i]->evaluate(chunk.get()));
            } else {
                src_col = chunk->get_column_by_index(i);
            }
            dst_col->append(*src_col);
            if (chunk == _chunks.front()) {
                auto it = col_ptr_index_map.find(src_col.get());
                if (it != col_ptr_index_map.end()) {
                    _col_index_map[it->second] = i;
                } else {
                    return Status::InternalError("unknown column index: " + std::to_string(i));
                }
            }
        }
        chunk.reset();
    }

    _chunks.clear();
    return Status::OK();
}

bool SpillPartitionChunkWriter::_mem_insufficent() {
    // Return false because we will trigger spill by sink memory manager.
    return false;
}

void SpillPartitionChunkWriter::_handle_err(const Status& st) {
    if (!st.ok()) {
        _error_handler(st);
    }
}

SchemaPtr SpillPartitionChunkWriter::_make_schema() {
    Fields fields;
    fields.reserve(_tuple_desc->slots().size());
    for (auto& slot : _tuple_desc->slots()) {
        auto field = build_field_from_slot_desc(*slot);
        fields.push_back(field);
    }

    SchemaPtr schema;
    if (_sort_ordering) {
        schema = std::make_shared<Schema>(std::move(fields), KeysType::DUP_KEYS, _sort_ordering->sort_key_idxes,
                                          std::make_shared<SortDescs>(_sort_ordering->sort_descs));
    } else {
        schema = std::make_shared<Schema>(std::move(fields), KeysType::DUP_KEYS, std::vector<uint32_t>(), nullptr);
    }
    return schema;
}

ChunkPtr SpillPartitionChunkWriter::_create_schema_chunk(const ChunkPtr& base_chunk, size_t num_rows) {
    if (!_schema) {
        const SchemaPtr& schema = base_chunk->schema();
        if (schema) {
            _schema = schema;
            if (_sort_ordering) {
                _schema->set_sort_key_idxes(_sort_ordering->sort_key_idxes);
                _schema->set_sort_descs(std::make_shared<SortDescs>(_sort_ordering->sort_descs));
            }
        } else {
            _schema = _make_schema();
        }
    }
    auto chunk = ChunkFactory::new_chunk(*_schema, num_rows);
    return chunk;
}

} // namespace starrocks::connector
