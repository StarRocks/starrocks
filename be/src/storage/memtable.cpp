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

#include "storage/memtable.h"

#include <memory>

#include "base/time/time.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/json_column.h"
#include "column/raw_data_visitor.h"
#include "column/sorting/sorting.h"
#include "common/config_ingest_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/logging.h"
#include "gutil/strings/substitute.h"
#include "io/io_profiler.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/load_fail_point.h"
#include "storage/chunk_helper.h"
#include "storage/flexible_row_merger.h"
#include "storage/memtable_sink.h"
#include "storage/non_retryable_load_errors.h"
#include "storage/row_store_encoder.h"
#include "storage/row_store_encoder_factory.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/primary_key_encoder.h"
#include "types/logical_type_infra.h"

namespace starrocks {

// TODO(cbl): move to common space latter
static const string LOAD_OP_COLUMN = "__op";

#define ADD_COUNTER_RELAXED(counter, value) counter.fetch_add(value, std::memory_order_relaxed)

Schema MemTable::convert_schema(const TabletSchemaCSPtr& tablet_schema,
                                const std::vector<SlotDescriptor*>* slot_descs) {
    if (tablet_schema->keys_type() == KeysType::PRIMARY_KEYS) {
        const auto& last_column = tablet_schema->columns().back();
        // remove last __row column if exists, because it's not used in memtable
        int ncolumn = tablet_schema->num_columns();
        if (last_column.name() == Schema::FULL_ROW_COLUMN) {
            ncolumn--;
        }
        vector<ColumnId> column_idxes;
        column_idxes.reserve(ncolumn);
        for (ColumnId i = 0; i < ncolumn; i++) {
            column_idxes.push_back(i);
        }
        Schema schema = Schema(tablet_schema->schema(), column_idxes, tablet_schema->schema()->sort_key_idxes());
        if (slot_descs != nullptr && slot_descs->back()->col_name() == LOAD_OP_COLUMN) {
            // load slots have __op field, so add to _vectorized_schema
            auto op_column =
                    std::make_shared<starrocks::Field>((ColumnId)-1, LOAD_OP_COLUMN, LogicalType::TYPE_TINYINT, false);
            op_column->set_aggregate_method(STORAGE_AGGREGATE_REPLACE);
            schema.append(op_column);
        }
        return schema;
    } else {
        return ChunkHelper::convert_schema(tablet_schema);
    }
}

Status MemTable::prepare(PrimaryKeyEncodingType pk_encoding_type) {
    if (_slot_descs != nullptr) {
        // insert() fills memtable column i from the load's slot i, so the load must bring one slot per column
        // of the write schema, the row-store column aside (insert() encodes that one itself). The FE plans the
        // slots and the write schema together. Should they still disagree -- one of them read before a schema
        // change and the other after -- a column without a slot would stay empty while the others fill up, and
        // sorting the memtable would read rows that column does not have. Fail the load instead.
        size_t num_slot_fields = _vectorized_schema->num_fields();
        if (_keys_type == KeysType::PRIMARY_KEYS && num_slot_fields > 0 &&
            _vectorized_schema->field(num_slot_fields - 1)->name() == Schema::FULL_ROW_COLUMN) {
            num_slot_fields--;
        }
        if (_slot_descs->size() != num_slot_fields) {
            return Status::InternalError(fmt::format(
                    "memtable of tablet {}: the load carries {} columns but its write schema has {}, so the load was "
                    "planned against another version of the table schema. Retry the load",
                    _tablet_id, _slot_descs->size(), num_slot_fields));
        }
    }
    if (_keys_type != KeysType::DUP_KEYS) {
        // The ChunkAggregator used by MemTable may be used to aggregate into a large Chunk,
        // which is not suitable for obtaining Chunk from ColumnPool,
        // otherwise it will take up a lot of memory and may not be released.
        ASSIGN_OR_RETURN(_aggregator, ChunkAggregator::create(_vectorized_schema, 0, INT_MAX, 0));
    }
    if (_keys_type == KeysType::PRIMARY_KEYS) {
        if (pk_encoding_type == PrimaryKeyEncodingType::PK_ENCODING_TYPE_NONE) {
            return Status::InternalError("invalid primary key encoding type");
        }
        _pk_encoding_type = pk_encoding_type;
    }
    return Status::OK();
}

MemTable::MemTable(int64_t tablet_id, const Schema* schema, const std::vector<SlotDescriptor*>* slot_descs,
                   MemTableSink* sink, std::string merge_condition, MemTracker* mem_tracker)
        : _tablet_id(tablet_id),
          _vectorized_schema(schema),
          _slot_descs(slot_descs),
          _keys_type(schema->keys_type()),
          _sink(sink),
          _aggregator(nullptr),
          _merge_condition(std::move(merge_condition)),
          _max_buffer_size(config::write_buffer_size),
          _mem_tracker(mem_tracker) {
    if (_keys_type == KeysType::PRIMARY_KEYS && _slot_descs != nullptr &&
        _slot_descs->back()->col_name() == LOAD_OP_COLUMN) {
        _has_op_slot = true;
    }
}

MemTable::MemTable(int64_t tablet_id, const Schema* schema, const std::vector<SlotDescriptor*>* slot_descs,
                   MemTableSink* sink, MemTracker* mem_tracker)
        : _tablet_id(tablet_id),
          _vectorized_schema(schema),
          _slot_descs(slot_descs),
          _keys_type(schema->keys_type()),
          _sink(sink),
          _aggregator(nullptr),
          _max_buffer_size(config::write_buffer_size),
          _mem_tracker(mem_tracker) {
    if (_keys_type == KeysType::PRIMARY_KEYS && _slot_descs != nullptr &&
        _slot_descs->back()->col_name() == LOAD_OP_COLUMN) {
        _has_op_slot = true;
    }
}

MemTable::MemTable(int64_t tablet_id, const Schema* schema, MemTableSink* sink, int64_t max_buffer_size,
                   MemTracker* mem_tracker)
        : _tablet_id(tablet_id),
          _vectorized_schema(schema),
          _slot_descs(nullptr),
          _keys_type(schema->keys_type()),
          _sink(sink),
          _aggregator(nullptr),
          _max_buffer_size(max_buffer_size),
          _mem_tracker(mem_tracker) {}

MemTable::~MemTable() = default;

size_t MemTable::memory_usage() const {
    size_t size = 0;

    // used for sort
    size += sizeof(PermutationItem) * _permutations.size();
    size += sizeof(uint32_t) * _selective_values.size();

    // _result_chunk is the final result before flush
    if (_result_chunk != nullptr && _result_chunk->num_rows() > 0) {
        size += _result_chunk->memory_usage();
    }

    // _aggregator_memory_usage is 0 if keys type is DUP_KEYS
    return size + _chunk_memory_usage + _aggregator_memory_usage;
}

size_t MemTable::write_buffer_size() const {
    if (_chunk == nullptr) {
        return 0;
    }

    // _aggregator_bytes_usage is 0 if keys type is DUP_KEYS
    return _chunk_bytes_usage + _aggregator_bytes_usage;
}

size_t MemTable::write_buffer_rows() const {
    return _total_rows - _merged_rows;
}

bool MemTable::is_full() const {
    return write_buffer_size() >= _max_buffer_size || write_buffer_rows() >= _max_buffer_row;
}

bool MemTable::check_supported_column_partial_update(const Chunk& chunk) {
    return _vectorized_schema->field_names().back() != Schema::FULL_ROW_COLUMN ||
           chunk.num_columns() == _vectorized_schema->num_fields() - 1;
}

StatusOr<bool> MemTable::insert(const Chunk& chunk, const uint32_t* indexes, uint32_t from, uint32_t size) {
    auto start_time = MonotonicMicros();
    DeferOp defer([&]() { ADD_COUNTER_RELAXED(_stats.insert_time_ns, MonotonicMicros() - start_time); });
    ADD_COUNTER_RELAXED(_stats.insert_count, 1);
    if (_chunk == nullptr) {
        _chunk = ChunkFactory::new_chunk(*_vectorized_schema, 0);
    }

    bool is_column_with_row = false;
    auto full_row_col = BinaryColumn::create();
    if (_keys_type == PRIMARY_KEYS) {
        std::unique_ptr<Schema> schema_without_full_row_column;
        if (_vectorized_schema->field_names().back() == Schema::FULL_ROW_COLUMN) {
            DCHECK_GE(chunk.num_columns(), _vectorized_schema->num_fields() - 1);
            std::vector<ColumnId> cids(_vectorized_schema->num_fields() - 1);
            for (int i = 0; i < _vectorized_schema->num_fields() - 1; i++) {
                cids[i] = i;
            }
            schema_without_full_row_column = std::make_unique<Schema>(const_cast<Schema*>(_vectorized_schema), cids);
            is_column_with_row = true;
            // add row column
            auto row_encoder = RowStoreEncoderFactory::instance()->get_or_create_encoder(SIMPLE);
            (void)row_encoder->encode_chunk_to_full_row_column(*schema_without_full_row_column, chunk,
                                                               full_row_col.get());
        } else if (_flexible_columns == nullptr) {
            // when doing schema change, the chunk has shadow columns,
            // so the columns in the chunk will be more than the fields in the schema.
            DCHECK_GE(chunk.num_columns(), _vectorized_schema->num_fields());
        }
    }

    // Flexible partial update: the sender leaves out of a chunk every column that none of its rows declares
    // (PTabletWriterAddChunkRequest.flexible_column_subset), while this memtable holds the columns that the rows
    // inserted so far declare. The rows of the chunk take a placeholder in such a column, which neither the merge
    // nor the publish reads, as in the columns widen() adds. A key column, "__cset__" and "__op" are in every
    // chunk; checked before any column grows, so that a failed insert leaves the memtable as it was.
    if (_flexible_columns != nullptr && _slot_descs != nullptr) {
        for (int i = 0; i < _slot_descs->size(); ++i) {
            const SlotDescriptor* slot = (*_slot_descs)[i];
            if (!chunk.is_slot_exist(slot->id()) &&
                (i < _vectorized_schema->num_key_fields() || slot->col_name() == LOAD_CSET_COLUMN ||
                 slot->col_name() == LOAD_OP_COLUMN)) {
                return Status::InternalError(
                        fmt::format("flexible partial update: the load chunk for tablet {} lacks column '{}'",
                                    _tablet_id, slot->col_name()));
            }
        }
    }

    size_t cur_row_count = _chunk->num_rows();
    // The bytes of the placeholders, which the memory of `chunk` below does not count.
    size_t placeholder_bytes = 0;
    if (_slot_descs != nullptr) {
        // For schema change, FE will construct a shadow column.
        // The shadow column is not exist in _vectorized_schema
        // So the chunk can only be accessed by the subscript
        // instead of the column name.
        for (int i = 0; i < _slot_descs->size(); ++i) {
            auto* dest = _chunk->get_column_raw_ptr_by_index(i);
            if (_flexible_columns != nullptr && !chunk.is_slot_exist((*_slot_descs)[i]->id())) {
                dest->append_default(size);
                placeholder_bytes += dest->byte_size(cur_row_count, size);
                continue;
            }
            const ColumnPtr& src = chunk.get_column_by_slot_id((*_slot_descs)[i]->id());
            dest->append_selective(*src, indexes, from, size);
        }
        if (is_column_with_row) {
            auto dest = _chunk->get_column_raw_ptr_by_name(Schema::FULL_ROW_COLUMN);
            dest->append(*full_row_col.get());
        }
    } else {
        for (int i = 0; i < _vectorized_schema->num_fields(); i++) {
            const ColumnPtr& src = chunk.get_column_by_index(i);
            auto* dest = _chunk->get_column_raw_ptr_by_index(i);
            dest->append_selective(*src, indexes, from, size);
            if (is_column_with_row && i == _vectorized_schema->num_fields() - 1) {
                dest->append(*full_row_col.get());
            }
        }
    }

    // The buffer accumulates across inserts and is only measured against its budget afterwards, so
    // it can end up holding more than a column can address with uint32 offsets even when every
    // chunk that went into it was fine on its own. Everything downstream -- the flushed segment and
    // the apply that reads it back -- inherits the wrapped offsets, so stop here instead.
    if (auto st = _chunk->capacity_limit_reached(); !st.ok()) {
        return Status::CapacityLimitExceed(fmt::format(
                "memtable of tablet {} is too large to flush: {}. Reduce the number of rows per batch, or the size "
                "of the string/array values in it.",
                _tablet_id, st.message()));
    }

    // `chunk` is shared by every tablet the load writes to; only `size` of its rows are in this memtable.
    if (chunk.has_rows()) {
        _chunk_memory_usage += chunk.memory_usage() * size / chunk.num_rows() + placeholder_bytes;
        _chunk_bytes_usage += _chunk->bytes_usage(cur_row_count, size);
        _total_rows += size;
    }

    // if memtable is full, push it to the flush executor,
    // and create a new memtable for incoming data
    bool suggest_flush = false;
    // When parallel memtable finalize is enabled, skip the early merge optimization here.
    // The merge will be done during finalize() in the flush thread instead.
    // This avoids redundant merge operations and allows the write thread to return
    // earlier, improving overall throughput by parallelizing write and finalize operations.
    // A flexible partial update merges the rows of a key only once, in finalize(): the aggregator of an
    // early merge would let the last row of a key replace the rows before it.
    if (is_full() && !config::enable_parallel_memtable_finalize && _flexible_row_merger == nullptr) {
        size_t orig_bytes = write_buffer_size();
        RETURN_IF_ERROR(_merge());
        size_t new_bytes = write_buffer_size();
        if (new_bytes > orig_bytes * 2 / 3 && _merge_count <= 1) {
            // this means aggregate doesn't remove enough duplicate rows,
            // keep inserting into the buffer will cause additional sort&merge,
            // the cost of extra sort&merge is greater than extra flush IO,
            // so flush is suggested even buffer is not full
            suggest_flush = true;
        }
    }
    if (is_full()) {
        suggest_flush = true;
    }

    return suggest_flush;
}

Status MemTable::widen(std::shared_ptr<const FlexibleColumns> wider) {
    // The rows of a flexible memtable merge only in finalize() (see insert()), so no aggregator state refers to
    // the columns yet.
    if (_flexible_row_merger == nullptr || _flexible_columns == nullptr || _merge_count > 0 ||
        _result_chunk != nullptr) {
        return Status::InternalError(fmt::format("memtable of tablet {} cannot widen", _tablet_id));
    }
    const Schema* schema = wider->schema.get();
    const std::vector<SlotDescriptor*>* slot_descs = &wider->slots;
    const std::vector<uint32_t>* fields = &wider->fields;
    const std::vector<uint32_t>* held = &_flexible_columns->fields;
    if (fields->size() != schema->num_fields() || slot_descs->size() != schema->num_fields()) {
        return Status::InternalError(
                fmt::format("memtable of tablet {}: the widened schema has {} fields, {} slots "
                            "and {} mapped fields",
                            _tablet_id, schema->num_fields(), slot_descs->size(), fields->size()));
    }
    if (_chunk != nullptr) {
        const size_t num_rows = _chunk->num_rows();
        // Every column is made first and the chunk once: a debug build checks on each update of a chunk's column that
        // every column holds the chunk's rows (Chunk::check_or_die()), which a chunk filled one column at a time does
        // not.
        Columns columns;
        columns.reserve(fields->size());
        size_t kept = 0;
        size_t added_bytes = 0;
        size_t added_memory = 0;
        for (size_t c = 0; c < fields->size(); ++c) {
            if (kept < held->size() && (*held)[kept] == (*fields)[c]) {
                columns.emplace_back(_chunk->get_column_by_index(kept));
                ++kept;
            } else {
                auto column = ChunkFactory::column_from_field(*schema->field(c));
                column->append_default(num_rows);
                added_bytes += column->byte_size();
                added_memory += column->memory_usage();
                columns.emplace_back(std::move(column));
            }
        }
        if (kept != held->size()) {
            return Status::InternalError(
                    fmt::format("memtable of tablet {}: the widened schema drops a column it holds", _tablet_id));
        }
        _chunk = std::make_shared<Chunk>(std::move(columns), std::make_shared<Schema>(*schema));
        _chunk_bytes_usage += added_bytes;
        _chunk_memory_usage += added_memory;
    }
    _vectorized_schema = schema;
    _slot_descs = slot_descs;
    // Frees the columns the memtable held, unless a memtable that is still flushing holds them too.
    _flexible_columns = std::move(wider);
    ASSIGN_OR_RETURN(_aggregator, ChunkAggregator::create(_vectorized_schema, 0, INT_MAX, 0));
    return Status::OK();
}

Status MemTable::finalize() {
    if (_chunk == nullptr) {
        return Status::OK();
    }

    int64_t duration_ns = 0;
    {
        SCOPED_RAW_TIMER(&duration_ns);

        if (_keys_type != KeysType::DUP_KEYS) {
            if (_merge_count == 0 && _chunk->num_rows() > 0) {
                // Nothing was merged while inserting (the default with parallel finalize), so the rows sort and
                // aggregate once, here.
                int64_t t1 = MonotonicMicros();
                RETURN_IF_ERROR(_sort(true));
                int64_t t2 = MonotonicMicros();
                RETURN_IF_ERROR(_aggregate_final());
                int64_t t3 = MonotonicMicros();
                ++_merge_count;
                VLOG(2) << strings::Substitute("memtable final sort:$0 agg:$1 total:$2", t2 - t1, t3 - t2, t3 - t1);
            } else {
                if (_chunk->num_rows() > 0) {
                    // merge last undo merge
                    RETURN_IF_ERROR(_merge());
                }

                if (_merge_count > 1) {
                    _chunk = _aggregator->aggregate_result();
                    _aggregator->aggregate_reset();

                    int64_t t1 = MonotonicMicros();
                    RETURN_IF_ERROR(_sort(true));
                    int64_t t2 = MonotonicMicros();
                    RETURN_IF_ERROR(_aggregate_final());
                    int64_t t3 = MonotonicMicros();
                    VLOG(2) << strings::Substitute("memtable final sort:$0 agg:$1 total:$2", t2 - t1, t3 - t2, t3 - t1);
                } else {
                    // if there is only one data chunk and merge once,
                    // no need to perform an additional merge.
                    _chunk.reset();
                    _result_chunk = _aggregator->aggregate_result();
                }
            }
            _chunk_memory_usage = 0;
            _chunk_bytes_usage = 0;

            if (_keys_type == PRIMARY_KEYS &&
                PrimaryKeyEncoder::encode_exceed_limit(*_vectorized_schema, *_result_chunk.get(), 0,
                                                       _result_chunk->num_rows(), config::primary_key_limit_size,
                                                       _pk_encoding_type)) {
                _aggregator.reset();
                _aggregator_memory_usage = 0;
                _aggregator_bytes_usage = 0;
                return Status::Cancelled(kPrimaryKeySizeExceedError);
            }
            if (_has_op_slot && !_sink->keep_op_column()) {
                // TODO(cbl): mem_tracker
                ChunkPtr upserts;
                RETURN_IF_ERROR(_split_upserts_deletes(_result_chunk, &upserts, &_deletes));
                if (_result_chunk != upserts) {
                    _result_chunk = upserts;
                }
            } else if (_has_op_slot && !_merge_condition.empty()) {
                // The op-aware spill path (keep_op_column) skips _split_upserts_deletes, which is where a
                // DELETE combined with a merge condition is rejected. Enforce the same rejection here so
                // such a load fails consistently instead of the spill merge silently applying the delete.
                size_t op_column_id = _result_chunk->num_columns() - 1;
                RawDataVisitor visitor;
                RETURN_IF_ERROR(_result_chunk->get_column_by_index(op_column_id)->accept(&visitor));
                const auto* ops = visitor.result();
                for (size_t i = 0; i < _result_chunk->num_rows(); i++) {
                    if (ops[i] == TOpType::DELETE) {
                        return Status::InternalError(fmt::format(
                                "memtable of tablet {} delete with condition column {}", _tablet_id, _merge_condition));
                    }
                }
            }
            // When the sink keeps the __op column (spill path), _result_chunk retains __op and is not
            // split here; the sink resolves the upsert/delete order during its merge (see flush()).
            if (_keys_type == KeysType::PRIMARY_KEYS) {
                std::vector<ColumnId> primary_key_idxes(_vectorized_schema->num_key_fields());
                for (ColumnId i = 0; i < _vectorized_schema->num_key_fields(); ++i) {
                    primary_key_idxes[i] = i;
                }
                const auto& sort_key_idxes = _vectorized_schema->sort_key_idxes();
                // if sort key columns are different with key columns, resort.
                if (std::mismatch(sort_key_idxes.begin(), sort_key_idxes.end(), primary_key_idxes.begin(),
                                  primary_key_idxes.end())
                            .first != sort_key_idxes.end()) {
                    _chunk = _result_chunk;
                    RETURN_IF_ERROR(_sort(true, true));
                }
            }
            _aggregator.reset();
            _aggregator_memory_usage = 0;
            _aggregator_bytes_usage = 0;
        } else {
            RETURN_IF_ERROR(_sort(true));
        }
    }
    // Release the input chunk after finalize to free memory earlier.
    // The finalized data is now in _result_chunk which will be used for flush.
    // This is especially important when parallel finalize is enabled, as it allows
    // the memory to be reclaimed before the flush I/O completes.
    _chunk.reset();

    ADD_COUNTER_RELAXED(_stats.finalize_time_ns, duration_ns);
    StorageMetrics::instance()->memtable_finalize_task_total.increment(1);
    StorageMetrics::instance()->memtable_finalize_duration_us.increment(duration_ns / 1000);
    return Status::OK();
}

// Flush the memtable data through the configured sink
// @param slot_idx: slot index from flush token, passed through to the sink to maintain
//                  flush order when parallel flush is enabled
Status MemTable::flush(SegmentPB* seg_info, bool eos, int64_t* flush_data_size, int64_t slot_idx) {
    FAIL_POINT_TRIGGER_EXECUTE(load_memtable_flush, MEMTABLE_FLUSH_FP_ACTION(_sink->txn_id(), _sink->tablet_id()));
    if (UNLIKELY(_result_chunk == nullptr)) {
        _sink->on_empty_flush(slot_idx);
        return Status::OK();
    }
    if (auto st = _result_chunk->capacity_limit_reached(); !st.ok()) {
        return Status::InternalError(fmt::format("memtable of tablet {} reache the capacity limit, detail msg: {}",
                                                 _tablet_id, st.message()));
    }
    auto scope = IOProfiler::scope(IOProfiler::TAG_LOAD, _tablet_id);
    int64_t duration_ns = 0;
    {
        SCOPED_RAW_TIMER(&duration_ns);
        if (_flexible_columns != nullptr && _flexible_columns->segment_schema != nullptr) {
            RETURN_IF_ERROR(_sink->set_segment_schema(_flexible_columns->segment_schema));
        }
        // Pass slot_idx to sink for ordering in parallel flush scenarios
        if (_deletes) {
            RETURN_IF_ERROR(_sink->flush_chunk_with_deletes(*_result_chunk, *_deletes, seg_info, eos, flush_data_size,
                                                            slot_idx));
        } else if (_has_op_slot && _sink->keep_op_column()) {
            // Spill path: _result_chunk still carries the trailing __op column; the sink spills it and
            // resolves upsert/delete order during the merge.
            RETURN_IF_ERROR(_sink->flush_chunk_with_op(*_result_chunk, seg_info, eos, flush_data_size, slot_idx));
        } else {
            RETURN_IF_ERROR(_sink->flush_chunk(*_result_chunk, seg_info, eos, flush_data_size, slot_idx));
        }
    }
    auto io_stat = scope.current_scoped_tls_io();
    ADD_COUNTER_RELAXED(_stats.flush_time_ns, duration_ns);
    ADD_COUNTER_RELAXED(_stats.io_time_ns, io_stat.write_time_ns + io_stat.sync_time_ns);
    ADD_COUNTER_RELAXED(_stats.flush_memory_size, memory_usage());
    ADD_COUNTER_RELAXED(_stats.flush_disk_size, io_stat.write_bytes);

    StorageMetrics::instance()->memtable_flush_total.increment(1);
    StorageMetrics::instance()->memtable_flush_duration_us.increment(_stats.flush_time_ns / 1000);
    StorageMetrics::instance()->memtable_flush_io_time_us.increment(_stats.io_time_ns / 1000);
    StorageMetrics::instance()->memtable_flush_memory_bytes_total.increment(_stats.flush_memory_size);
    StorageMetrics::instance()->memtable_flush_disk_bytes_total.increment(_stats.flush_disk_size);
    VLOG(2) << "memtable of tablet " << _tablet_id << " flush duration: " << _stats.flush_time_ns / 1000 << "us, "
            << "io time: " << _stats.io_time_ns / 1000 << "us, memory bytes: " << _stats.flush_memory_size
            << ", disk bytes: " << _stats.flush_disk_size;
    return Status::OK();
}

Status MemTable::_merge() {
    if (_chunk == nullptr || _keys_type == KeysType::DUP_KEYS) {
        return Status::OK();
    }

    int64_t t1 = MonotonicMicros();
    RETURN_IF_ERROR(_sort(false));
    int64_t t2 = MonotonicMicros();
    RETURN_IF_ERROR(_aggregate(false));
    int64_t t3 = MonotonicMicros();
    VLOG(2) << strings::Substitute("memtable sort:$0 agg:$1 total:$2", t2 - t1, t3 - t2, t3 - t1);
    ++_merge_count;
    return Status::OK();
}

Status MemTable::_aggregate(bool is_final, bool* skipped) {
    if (_result_chunk == nullptr || _result_chunk->num_rows() <= 0) {
        return Status::OK();
    }
    auto start_time = MonotonicNanos();
    DeferOp defer([&]() { ADD_COUNTER_RELAXED(_stats.agg_time_ns, MonotonicNanos() - start_time); });
    DCHECK(_result_chunk->num_rows() < INT_MAX);
    DCHECK(_aggregator->source_exhausted());

    if (_flexible_row_merger != nullptr) {
        // insert() skips the early merges, so this is the only aggregation and the keys the aggregator sees
        // are unique.
        DCHECK_EQ(0, _merge_count);
        RETURN_IF_ERROR(_flexible_row_merger->merge(
                &_result_chunk, _flexible_columns != nullptr ? &_flexible_columns->fields : nullptr));
    }

    _aggregator->update_source(_result_chunk);

    DCHECK(_aggregator->is_do_aggregate());

    if (skipped != nullptr && _aggregator->source_merged_rows() == 0) {
        // Every key is unique, so the sorted rows are the result as they are: aggregating would copy each row
        // into a new chunk, value column by value column, without changing any of them.
        *skipped = true;
        return Status::OK();
    }
    ADD_COUNTER_RELAXED(_stats.agg_count, 1);

    _aggregator->aggregate();
    _aggregator_memory_usage = _aggregator->memory_usage();
    _aggregator_bytes_usage = _aggregator->bytes_usage();

    // impossible finish
    DCHECK(!_aggregator->is_finish());
    DCHECK(_aggregator->source_exhausted());
    _merged_rows = _aggregator->merged_rows();

    if (is_final) {
        _result_chunk.reset();
    } else {
        _result_chunk->reset();
    }
    return Status::OK();
}

Status MemTable::_aggregate_final() {
    bool skipped = false;
    RETURN_IF_ERROR(_aggregate(true, _flexible_row_merger == nullptr ? &skipped : nullptr));
    if (!skipped) {
        _result_chunk = _aggregator->aggregate_result();
    }
    return Status::OK();
}

Status MemTable::_sort(bool is_final, bool by_sort_key) {
    auto start_time = MonotonicNanos();
    DeferOp defer([&]() { ADD_COUNTER_RELAXED(_stats.sort_time_ns, MonotonicNanos() - start_time); });
    ADD_COUNTER_RELAXED(_stats.sort_count, 1);
    SmallPermutation perm = create_small_permutation(static_cast<uint32_t>(_chunk->num_rows()));
    std::swap(perm, _permutations);

    // sort key column has some limitation right now:
    // 1. DUPLICATE TABLE and PRIMARY TABLE: no limitation
    // 2. AGGREGATE TABLE and UNIQUE TABLE: sort key columns must inclue all key columns and can not
    //    have any other columns.
    // For non-pk tables, we always sort data according to the sort key columns, as this does not affect the
    // results of the aggregation.
    // For PK tables, we need to first sort by primary key columns and remove duplicate rows, and then re-sort
    // according to the sort key columns.
    if (_keys_type != KeysType::PRIMARY_KEYS) {
        by_sort_key = true;
    }
    RETURN_IF_ERROR(_sort_column_inc(by_sort_key));
    if (is_final) {
        // No need to reserve, it will be reserve in IColumn::append_selective(),
        // Otherwise it will use more peak memory
        _result_chunk = _chunk->clone_empty_with_schema(0);
        _append_to_sorted_chunk(_chunk.get(), _result_chunk.get(), true);
        _chunk.reset();
    } else {
        _result_chunk = _chunk->clone_empty_with_schema();
        _append_to_sorted_chunk(_chunk.get(), _result_chunk.get(), false);
        _chunk->reset();
    }
    _chunk_memory_usage = 0;
    _chunk_bytes_usage = 0;
    return Status::OK();
}

void MemTable::_append_to_sorted_chunk(Chunk* src, Chunk* dest, bool is_final) {
    DCHECK_EQ(src->num_rows(), _permutations.size());
    permutate_to_selective(_permutations, &_selective_values);
    if (is_final) {
        dest->rolling_append_selective(*src, _selective_values.data(), 0, src->num_rows());
    } else {
        dest->append_selective(*src, _selective_values.data(), 0, src->num_rows());
    }
}

Status MemTable::_split_upserts_deletes(ChunkPtr& src, ChunkPtr* upserts, MutableColumnPtr* deletes) {
    size_t op_column_id = src->num_columns() - 1;
    auto op_column = src->get_column_by_index(op_column_id);
    src->remove_column_by_index(op_column_id);
    size_t nrows = src->num_rows();
    RawDataVisitor visitor;
    RETURN_IF_ERROR(op_column->accept(&visitor));
    const auto* ops = visitor.result();
    size_t ndel = 0;
    for (size_t i = 0; i < nrows; i++) {
        ndel += (ops[i] == TOpType::DELETE);
    }
    size_t nupsert = nrows - ndel;
    if (ndel == 0) {
        // no deletes, short path
        *upserts = src;
        return Status::OK();
    }
    if (!_merge_condition.empty()) {
        // Do not support delete with condition now
        return Status::InternalError(
                fmt::format("memtable of tablet {} delete with condition column {}", _tablet_id, _merge_condition));
    }
    vector<uint32_t> indexes[2];
    indexes[TOpType::UPSERT].reserve(nupsert);
    indexes[TOpType::DELETE].reserve(ndel);
    for (uint32_t i = 0; i < nrows; i++) {
        // ops == 0: upsert  otherwise: delete
        indexes[ops[i] == TOpType::UPSERT ? TOpType::UPSERT : TOpType::DELETE].push_back(i);
    }
    *upserts = src->clone_empty_with_schema(nupsert);
    (*upserts)->append_selective(*src, indexes[TOpType::UPSERT].data(), 0, nupsert);
    if (!(*deletes)) {
        auto st = PrimaryKeyEncoder::create_column(*_vectorized_schema, deletes, _pk_encoding_type);
        if (!st.ok()) {
            LOG(ERROR) << "create column for primary key encoder failed, schema:" << *_vectorized_schema
                       << ", status:" << st.to_string();
            return st;
        }
    }
    if (*deletes == nullptr) {
        return Status::RuntimeError("deletes pointer is null");
    } else {
        (*deletes)->reset_column();
    }
    auto& delidx = indexes[TOpType::DELETE];
    PrimaryKeyEncoder::encode_selective(*_vectorized_schema, *src, delidx.data(), delidx.size(), deletes->get(),
                                        _pk_encoding_type);
    return Status::OK();
}

Status MemTable::_sort_column_inc(bool by_sort_key) {
    Columns columns;
    std::vector<ColumnId> sort_key_idxes;
    if (by_sort_key) {
        sort_key_idxes = _vectorized_schema->sort_key_idxes();
        if (sort_key_idxes.empty()) {
            for (ColumnId i = 0; i < _vectorized_schema->num_key_fields(); ++i) {
                sort_key_idxes.push_back(i);
            }
        }
        if (_keys_type == AGG_KEYS || _keys_type == UNIQUE_KEYS) {
            // check sort_key_idxes is equal to keys
            std::vector<ColumnId> tmp = sort_key_idxes;
            std::sort(tmp.begin(), tmp.end());
            std::vector<ColumnId> key_idxes;
            key_idxes.resize(_vectorized_schema->num_key_fields());
            std::iota(key_idxes.begin(), key_idxes.end(), 0);
            if (!std::equal(tmp.begin(), tmp.end(), key_idxes.begin(), key_idxes.end())) {
                std::string msg = strings::Substitute("tablet type: $0 sort key columns is different with key columns",
                                                      _keys_type);
                LOG(ERROR) << msg;
                return Status::InternalError(msg);
            }
        }
    } else {
        for (ColumnId i = 0; i < _vectorized_schema->num_key_fields(); ++i) {
            sort_key_idxes.push_back(i);
        }
    }

    for (auto sort_key_idx : sort_key_idxes) {
        columns.push_back(_chunk->get_column_by_index(sort_key_idx));
    }

    auto sort_descs = SortDescs::asc_null_first(sort_key_idxes.size());
    if (!_merge_condition.empty()) {
        for (int i = 0; i < _vectorized_schema->num_fields(); ++i) {
            if (_vectorized_schema->field(i)->name() == _merge_condition) {
                columns.push_back(_chunk->get_column_by_index(i));
                sort_descs.descs.emplace_back(1, -1);
                break;
            }
        }
    }

    Status st = stable_sort_and_tie_columns(false, columns, sort_descs, &_permutations);
    return st;
}

} // namespace starrocks
