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

#include "exec/pipeline/exchange/local_exchange.h"

#include <algorithm>
#include <memory>
#include <unordered_map>

#include "base/phmap/phmap.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "common/config_exec_flow_fwd.h"
#include "common/runtime_profile.h"
#include "connector/common/hive_partition_utils.h"
#include "connector/iceberg/iceberg_utils.h"
#include "exec/pipeline/exchange/shuffler.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "runtime/bucket_aware_partition.h"
#include "runtime/mem_tracker.h"

namespace starrocks::pipeline {
Status Partitioner::partition_chunk(const ChunkPtr& chunk, int32_t num_partitions,
                                    std::vector<uint32_t>& partition_row_indexes) {
    size_t num_rows = chunk->num_rows();

    // step1: compute shuffle channel ids.
    RETURN_IF_ERROR(shuffle_channel_ids(chunk, num_partitions));

    // step2: shuffle chunk into dest partitions.
    {
        _partition_row_indexes_start_points.assign(num_partitions + 1, 0);
        for (size_t i = 0; i < num_rows; ++i) {
            _partition_row_indexes_start_points[_shuffle_channel_id[i]]++;
        }
        // We make the last item equal with number of rows of this chunk.
        for (int32_t i = 1; i <= num_partitions; ++i) {
            _partition_row_indexes_start_points[i] += _partition_row_indexes_start_points[i - 1];
        }

        for (int32_t i = num_rows - 1; i >= 0; --i) {
            partition_row_indexes[_partition_row_indexes_start_points[_shuffle_channel_id[i]] - 1] = i;
            _partition_row_indexes_start_points[_shuffle_channel_id[i]]--;
        }
    }
    return Status::OK();
}

Status Partitioner::send_chunk(const ChunkPtr& chunk,
                               const std::shared_ptr<std::vector<uint32_t>>& partition_row_indexes) {
    size_t num_partitions = _source->get_sources().size();
    // If every shard is consumed before we return, dropping our `memory_entry` reference below performs the
    // last refund on this sink thread. Notify sinks after that, otherwise parked sink drivers may never be woken.
    // Declared before `memory_entry` so it runs after the entry is released.
    DeferOp notify([this]() {
        if (auto* exchanger = _source->exchanger(); exchanger != nullptr) {
            exchanger->notify_sink();
        }
    });
    // Unpack const columns now (instead of inside each per-source add_chunk) so the
    // accounted memory reflects the materialized post-unpack footprint. For const
    // columns the pre-unpack memory is O(1) while the buffered, unpacked memory is
    // O(num_rows); accounting before the unpack would let the manager undercount by
    // orders of magnitude and weaken is_full() back-pressure.
    chunk->unpack_and_duplicate_const_columns();
    // Account this chunk against the shared memory manager exactly once. The entry is
    // shared by every partition shard via shared_ptr, so the record is only released
    // when the last shard is consumed across all source operators.
    auto memory_entry = std::make_shared<ChunkBufferMemoryEntry>(_source->memory_manager(), chunk->memory_usage(),
                                                                 chunk->num_rows());
    for (size_t i = 0; i < num_partitions; ++i) {
        size_t from = partition_begin_offset(i);
        size_t size = partition_end_offset(i) - from;
        if (size == 0) {
            // No data for this partition.
            continue;
        }

        RETURN_IF_ERROR(_source->get_sources()[i]->add_chunk(chunk, partition_row_indexes, from, size, memory_entry));
    }
    TEST_SYNC_POINT("Partitioner::send_chunk::after_add_chunks");
    return Status::OK();
}

Status ShufflePartitioner::shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) {
    size_t num_rows = chunk->num_rows();
    if (_shuffler == nullptr) {
        _shuffler = std::make_unique<Shuffler>(_source->runtime_state()->func_version() <= 3, false, _part_type,
                                               _source->get_sources().size(), 1);
    }

    for (size_t i = 0; i < _partitions_columns.size(); ++i) {
        ASSIGN_OR_RETURN(_partitions_columns[i], _partition_expr_ctxs[i]->evaluate(chunk.get()));
        DCHECK(_partitions_columns[i] != nullptr);
    }

    // Compute hash for each partition column
    if (_part_type == TPartitionType::HASH_PARTITIONED) {
        if (_exchange_hash_function_version == 1) {
            // Use xxh3_hash for better performance
            _hash_values.assign(num_rows, HashUtil::XXH3_SEED_32);
            for (const ColumnPtr& column : _partitions_columns) {
                column->xxh3_hash(&_hash_values[0], 0, num_rows);
            }
        } else {
            // Default: use fnv_hash for backward compatibility
            _hash_values.assign(num_rows, HashUtil::FNV_SEED);
            for (const ColumnPtr& column : _partitions_columns) {
                column->fnv_hash(&_hash_values[0], 0, num_rows);
            }
        }
    } else if (_bucket_properties.empty()) {
        // The data distribution was calculated using CRC32_HASH,
        // and bucket shuffle need to use the same hash function when sending data
        _hash_values.assign(num_rows, 0);
        for (const ColumnPtr& column : _partitions_columns) {
            column->crc32_hash(&_hash_values[0], 0, num_rows);
        }
    } else {
        _hash_values.assign(num_rows, 0);
        for (int i = 0; i < _partitions_columns.size(); ++i) {
            _round_hashes.assign(num_rows, 0);
            bucket_hash_column(*_partitions_columns[i], _bucket_properties[i].bucket_func, _round_hashes.data(),
                               num_rows);
            // carefully keep same with exchange node
            for (int j = 0; j < num_rows; j++) {
                _hash_values[j] ^= _round_hashes[j];
            }
        }
    }

    _shuffle_channel_id.resize(num_rows);

    _shuffler->local_exchange_shuffle(_shuffle_channel_id, _hash_values, num_rows);
    return Status::OK();
}

Status RandomPartitioner::shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) {
    size_t num_rows = chunk->num_rows();
    _shuffle_channel_id.resize(num_rows, 0);
    {
        if (num_rows <= num_partitions) {
            std::iota(_shuffle_channel_id.begin(), _shuffle_channel_id.end(), 0);
        } else {
            size_t i = 0;
            for (; i < num_rows - num_partitions; i += num_partitions) {
                std::iota(_shuffle_channel_id.begin() + i, _shuffle_channel_id.begin() + i + num_partitions, 0);
            }
            if (i < num_rows - 1) {
                std::iota(_shuffle_channel_id.begin() + i, _shuffle_channel_id.end(), 0);
            }
        }
    }
    return Status::OK();
}

PartitionExchanger::PartitionExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                                       LocalExchangeSourceOperatorFactory* source, const TPartitionType::type part_type,
                                       std::vector<ExprContext*> partition_expr_ctxs,
                                       std::vector<TBucketProperty> bucket_properties)
        : LocalExchanger(strings::Substitute("Partition($0)", to_string(part_type)), memory_manager, source),
          _part_type(part_type),
          _partition_exprs(std::move(partition_expr_ctxs)),
          _bucket_properties(std::move(bucket_properties)) {}

void PartitionExchanger::incr_sinker() {
    LocalExchanger::incr_sinker();
    auto partitioner = std::make_unique<ShufflePartitioner>(_source, _part_type, _partition_exprs, _bucket_properties);
    // Set hash function version from runtime state if available
    if (_source->runtime_state() != nullptr) {
        int32_t exchange_hash_function_version = 0;
        if (_source->runtime_state()->query_options().__isset.exchange_hash_function_version) {
            exchange_hash_function_version = _source->runtime_state()->query_options().exchange_hash_function_version;
        }
        partitioner->set_exchange_hash_function_version(exchange_hash_function_version);
    }
    _partitioners.emplace_back(std::move(partitioner));
}

Status PartitionExchanger::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(LocalExchanger::prepare(state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_partition_exprs, state));
    RETURN_IF_ERROR(ExprExecutor::open(_partition_exprs, state));
    return Status::OK();
}

void PartitionExchanger::close(RuntimeState* state) {
    ExprExecutor::close(_partition_exprs, state);
    LocalExchanger::close(state);
}

Status PartitionExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t num_rows = chunk->num_rows();
    if (num_rows == 0) {
        return Status::OK();
    }

    size_t num_partitions = _source->get_sources().size();
    auto& partitioner = _partitioners[sink_driver_sequence];

    // Create a new partition_row_indexes here instead of reusing it in the partitioner.
    // The chunk and partition_row_indexes are cached in the queue of source operator,
    // and used later in pull_chunk() of source operator. If we reuse partition_row_indexes in partitioner,
    // it will be overwritten by the next time calling partitioner.partition_chunk().
    std::shared_ptr<std::vector<uint32_t>> partition_row_indexes = std::make_shared<std::vector<uint32_t>>(num_rows);
    RETURN_IF_ERROR(partitioner->partition_chunk(chunk, num_partitions, *partition_row_indexes));
    RETURN_IF_ERROR(partitioner->send_chunk(chunk, partition_row_indexes));
    return Status::OK();
}

OrderedPartitionExchanger::OrderedPartitionExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                                                     LocalExchangeSourceOperatorFactory* source,
                                                     std::vector<ExprContext*> partition_expr_ctxs)
        : LocalExchanger("OrderedPartition", memory_manager, source),
          _partition_exprs(std::move(partition_expr_ctxs)) {}

Status OrderedPartitionExchanger::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(LocalExchanger::prepare(state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_partition_exprs, state));
    RETURN_IF_ERROR(ExprExecutor::open(_partition_exprs, state));
    return Status::OK();
}

void OrderedPartitionExchanger::close(RuntimeState* state) {
    ExprExecutor::close(_partition_exprs, state);
    LocalExchanger::close(state);
}

Status OrderedPartitionExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    DCHECK_EQ(sink_driver_sequence, 0);

    const size_t cur_num_rows = chunk->num_rows();
    // Drop empty chunks: they carry no rows to route and no partition boundary. This also guards the
    // `cur_num_rows - 1` boundary-row indexing below from wrapping. Matches the other row-partition
    // exchangers, which all early-return on empty input.
    if (cur_num_rows == 0) {
        return Status::OK();
    }

    Columns partition_columns(_partition_exprs.size());
    for (size_t i = 0; i < partition_columns.size(); ++i) {
        ASSIGN_OR_RETURN(partition_columns[i], _partition_exprs[i]->evaluate(chunk.get()));
        DCHECK(partition_columns[i] != nullptr);
    }

    if (_channel_row_nums.empty()) {
        _channel_row_nums.resize(source_dop());
        _channel_row_nums.assign(source_dop(), 0);
    }

    std::vector<std::pair<size_t, ChunkPtr>> chunks;

    size_t min_channel_id = _find_min_channel_id();
    if (!_has_previous || _previous_channel_id == min_channel_id) {
        chunks.emplace_back(min_channel_id, chunk);
    } else {
        auto is_equal = [](const Columns& columns1, size_t offset1, const Columns& columns2, size_t offset2) {
            for (size_t i = 0; i < columns1.size(); ++i) {
                auto cmp = columns1[i]->compare_at(offset1, offset2, *columns2[i], 1);
                if (cmp != 0) {
                    return false;
                }
            }
            return true;
        };
        // Check if the joint of two consecutive chunks are the same.
        // _previous_partition_columns is an owned single-row copy of the previous chunk's last row (at
        // offset 0), so it stays valid even after the previous chunk has been handed to and mutated by
        // downstream operators.
        bool is_joint_equal = is_equal(_previous_partition_columns, 0, partition_columns, 0);

        if (!is_joint_equal) {
            // The first row of current chunk is the start of a new partition, so
            // send the chunk to the channel with the minimum number of rows.
            chunks.emplace_back(min_channel_id, chunk);
        } else {
            bool is_current_of_same_partition = is_equal(partition_columns, 0, partition_columns, cur_num_rows - 1);
            if (is_current_of_same_partition) {
                chunks.emplace_back(_previous_channel_id, chunk);
            } else {
                // Found partition end that belongs to the first row of current chunk, and split the chunk into two parts:
                // 1. The first part is the rows of the same partition as the last row of previous chunk, and send it to previous channel
                // 2. The second part is the rows of the different partition, and send it to the channel with the minimum number of rows.

                int64_t end = cur_num_rows;
                for (auto& column : partition_columns) {
                    end = ColumnHelper::find_first_not_equal(column.get(), 0, 0, end);
                }
                // First part: [0, end)
                ChunkPtr first_part = chunk->clone_empty();
                first_part->append(*chunk, 0, end);
                chunks.emplace_back(_previous_channel_id, first_part);

                // Second part: [end, cur_num_rows)
                ChunkPtr second_part = chunk->clone_empty();
                second_part->append(*chunk, end, cur_num_rows - end);
                chunks.emplace_back(min_channel_id, second_part);
            }
        }
    }

    // Clone the boundary (last) row of the partition key BEFORE publishing the chunk downstream. At this
    // point the chunk is still owned solely by this driver thread, so reading partition_columns is safe.
    // After add_chunk() the chunk may be mutated concurrently by downstream operators (AnalyticSinkOperator
    // appends window result columns and, on the LIMIT path, set_num_rows() resizes columns in place), so we
    // must not retain any reference that aliases it.
    Columns boundary_partition_columns = _clone_partition_key_row(partition_columns, cur_num_rows - 1);

    for (auto& kv : chunks) {
        _channel_row_nums[kv.first] += kv.second->num_rows();
        _source->get_sources()[kv.first]->add_chunk(kv.second);
    }

    _previous_channel_id = chunks.back().first;
    _previous_partition_columns = std::move(boundary_partition_columns);
    _has_previous = true;

    return Status::OK();
}

Columns OrderedPartitionExchanger::_clone_partition_key_row(const Columns& partition_columns, size_t row) {
    Columns result(partition_columns.size());
    for (size_t i = 0; i < partition_columns.size(); ++i) {
        auto cloned = partition_columns[i]->clone_empty();
        cloned->append(*partition_columns[i], row, 1);
        result[i] = std::move(cloned);
    }
    return result;
}

size_t OrderedPartitionExchanger::_find_min_channel_id() {
    return std::distance(_channel_row_nums.begin(),
                         std::min_element(_channel_row_nums.begin(), _channel_row_nums.end()));
}

KeyPartitionExchanger::KeyPartitionExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                                             LocalExchangeSourceOperatorFactory* source,
                                             std::vector<ExprContext*> partition_expr_ctxs, const size_t num_sinks,
                                             std::vector<std::string> transform_exprs)
        : LocalExchanger(strings::Substitute("KeyPartition"), memory_manager, source),
          _source(source),
          _partition_expr_ctxs(std::move(partition_expr_ctxs)),
          _transform_exprs(std::move(transform_exprs)) {}

Status KeyPartitionExchanger::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(LocalExchanger::prepare(state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_partition_expr_ctxs, state));
    RETURN_IF_ERROR(ExprExecutor::open(_partition_expr_ctxs, state));
    // Read exchange_hash_function_version from query options
    if (state->query_options().__isset.exchange_hash_function_version) {
        _exchange_hash_function_version = state->query_options().exchange_hash_function_version;
    }
    // Bound key-partition batching budget by the effective query memory limit so multi-driver
    // exchanges cannot exhaust a tight query/resource-group budget before pressure triggers draining.
    const auto& query_tracker = static_cast<const RuntimeState*>(state)->query_mem_tracker_ptr();
    if (query_tracker != nullptr) {
        const int64_t query_limit = query_tracker->lowest_limit();
        if (query_limit > 0) {
            _memory_manager->cap_max_memory_usage(std::max<size_t>(1, static_cast<size_t>(query_limit) / 2));
        }
    }
    return Status::OK();
}

void KeyPartitionExchanger::close(RuntimeState* state) {
    ExprExecutor::close(_partition_expr_ctxs, state);
    LocalExchanger::close(state);
}

Status KeyPartitionExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t num_rows = chunk->num_rows();
    size_t source_op_cnt = _source->get_sources().size();

    if (num_rows == 0) {
        return Status::OK();
    }

    const size_t num_part_cols = _partition_expr_ctxs.size();
    Columns partition_columns;
    partition_columns.reserve(num_part_cols);
    std::vector<const Column*> non_const_columns;
    non_const_columns.reserve(num_part_cols);
    for (size_t i = 0; i < num_part_cols; i++) {
        ASSIGN_OR_RETURN(auto partition_column, _partition_expr_ctxs[i]->evaluate(chunk.get()));
        if (!partition_column->is_constant() && !partition_column->only_null()) {
            non_const_columns.push_back(partition_column.get());
        }
        partition_columns.push_back(std::move(partition_column));
    }

    auto format_key_for_row = [&](size_t row, std::vector<std::optional<std::string>>* out_key) -> Status {
        out_key->clear();
        out_key->reserve(num_part_cols);
        for (size_t j = 0; j < num_part_cols; j++) {
            const auto& type = _partition_expr_ctxs[j]->root()->type();
            int8_t is_null = 0;
            std::string partition_value;
            if (!_transform_exprs.empty()) {
                ASSIGN_OR_RETURN(partition_value,
                                 connector::IcebergUtils::iceberg_column_value(type, partition_columns[j], row,
                                                                               _transform_exprs[j], is_null));
            } else {
                // column_value() spells NULL as "null", which would share a key with the string 'null'.
                is_null = partition_columns[j]->is_null(row);
                ASSIGN_OR_RETURN(partition_value,
                                 connector::HivePartitionUtils::column_value(type, partition_columns[j], row));
            }
            out_key->emplace_back(is_null ? std::nullopt : std::make_optional(std::move(partition_value)));
        }
        return Status::OK();
    };

    auto make_datum_for_row = [&](size_t row) {
        std::vector<std::pair<TypeDescriptor, ColumnPtr>> partition_datum;
        partition_datum.reserve(num_part_cols);
        for (size_t j = 0; j < num_part_cols; j++) {
            auto column = partition_columns[j]->clone_empty();
            column->append_datum(partition_columns[j]->get(row));
            partition_datum.emplace_back(_partition_expr_ctxs[j]->root()->type(), std::move(column));
        }
        return partition_datum;
    };

    auto rows_equal = [&](size_t lhs, size_t rhs) -> bool {
        for (const Column* col : non_const_columns) {
            if (col->compare_at(lhs, rhs, *col, 1) != 0) {
                return false;
            }
        }
        return true;
    };

    const uint32_t hash_seed = (_exchange_hash_function_version == 1) ? HashUtil::XXH3_SEED_32 : HashUtil::FNV_SEED;

    auto notify_on_pressure = [&]() {
        if (_source->is_memory_pressure_high()) {
            _source->notify_all_sources();
        }
    };

    // Fast path 1: 1-row chunk or all partition columns are constant / only-null.
    if (num_rows == 1 || non_const_columns.empty()) {
        uint32_t hash0 = hash_seed;
        if (_exchange_hash_function_version == 1) {
            for (auto& column : partition_columns) {
                column->xxh3_hash(&hash0, 0, 1);
            }
        } else {
            for (auto& column : partition_columns) {
                column->fnv_hash(&hash0, 0, 1);
            }
        }
        std::vector<std::optional<std::string>> partition_key;
        RETURN_IF_ERROR(format_key_for_row(0, &partition_key));
        auto partition_datum = make_datum_for_row(0);
        auto single_chunk = chunk->clone_empty_with_slot(num_rows);
        single_chunk->append(*chunk, 0, num_rows);
        RETURN_IF_ERROR(_source->get_sources()[hash0 % source_op_cnt]->add_chunk(partition_key, partition_datum,
                                                                                 std::move(single_chunk)));
        notify_on_pressure();
        return Status::OK();
    }

    std::vector<uint32_t> hash_values(num_rows, hash_seed);
    if (_exchange_hash_function_version == 1) {
        for (auto& column : partition_columns) {
            column->xxh3_hash(hash_values.data(), 0, num_rows);
        }
    } else {
        for (auto& column : partition_columns) {
            column->fnv_hash(hash_values.data(), 0, num_rows);
        }
    }

    // Fast path 2: all rows in this chunk belong to the same partition as row 0.
    const uint32_t hash0 = hash_values[0];
    bool all_same_partition = true;
    for (size_t i = 1; i < num_rows; ++i) {
        if (hash_values[i] != hash0 || !rows_equal(0, i)) {
            all_same_partition = false;
            break;
        }
    }
    if (all_same_partition) {
        std::vector<std::optional<std::string>> partition_key;
        RETURN_IF_ERROR(format_key_for_row(0, &partition_key));
        auto partition_datum = make_datum_for_row(0);
        auto single_chunk = chunk->clone_empty_with_slot(num_rows);
        single_chunk->append(*chunk, 0, num_rows);
        RETURN_IF_ERROR(_source->get_sources()[hash0 % source_op_cnt]->add_chunk(partition_key, partition_datum,
                                                                                 std::move(single_chunk)));
        notify_on_pressure();
        return Status::OK();
    }

    // Multi-partition path: group rows by distinct raw partition values using precomputed hash_values
    // so partition-key string formatting runs once per distinct partition instead of once per row.
    struct RawPartitionGroup {
        uint32_t first_row;
        int32_t next_in_bucket;
        std::vector<uint32_t> indices;
    };
    std::vector<RawPartitionGroup> raw_groups;
    raw_groups.reserve(16);
    phmap::flat_hash_map<uint32_t, int32_t> hash_to_group_head;
    hash_to_group_head.reserve(16);

    int32_t last_gid = -1;
    for (uint32_t i = 0; i < num_rows; ++i) {
        const uint32_t h = hash_values[i];
        if (last_gid >= 0 && hash_values[raw_groups[last_gid].first_row] == h &&
            rows_equal(raw_groups[last_gid].first_row, i)) {
            raw_groups[last_gid].indices.push_back(i);
            continue;
        }
        auto [it, inserted] = hash_to_group_head.try_emplace(h, -1);
        int32_t matched_gid = -1;
        if (!inserted) {
            for (int32_t gid = it->second; gid >= 0; gid = raw_groups[gid].next_in_bucket) {
                if (rows_equal(raw_groups[gid].first_row, i)) {
                    matched_gid = gid;
                    break;
                }
            }
        }
        if (matched_gid >= 0) {
            raw_groups[matched_gid].indices.push_back(i);
            last_gid = matched_gid;
        } else {
            int32_t new_gid = static_cast<int32_t>(raw_groups.size());
            raw_groups.push_back(RawPartitionGroup{i, it->second, {i}});
            it->second = new_gid;
            last_gid = new_gid;
        }
    }

    struct FormattedPartitionGroup {
        uint32_t first_row;
        std::vector<uint32_t> indices;
        std::vector<std::pair<TypeDescriptor, ColumnPtr>> datum;
    };
    std::map<std::vector<std::optional<std::string>>, FormattedPartitionGroup> key2group;
    std::vector<std::optional<std::string>> partition_key;
    for (auto& raw_group : raw_groups) {
        RETURN_IF_ERROR(format_key_for_row(raw_group.first_row, &partition_key));
        auto it = key2group.find(partition_key);
        if (it == key2group.end()) {
            key2group.emplace(partition_key, FormattedPartitionGroup{raw_group.first_row, std::move(raw_group.indices),
                                                                     make_datum_for_row(raw_group.first_row)});
        } else {
            auto& dst = it->second.indices;
            size_t mid = dst.size();
            dst.insert(dst.end(), raw_group.indices.begin(), raw_group.indices.end());
            std::inplace_merge(dst.begin(), dst.begin() + mid, dst.end());
        }
    }

    for (auto& [key, group] : key2group) {
        uint32_t shuffle_channel_id = hash_values[group.first_row] % source_op_cnt;
        auto partial_chunk = chunk->clone_empty_with_slot(group.indices.size());
        partial_chunk->append_selective(*chunk, group.indices.data(), 0, group.indices.size());
        RETURN_IF_ERROR(
                _source->get_sources()[shuffle_channel_id]->add_chunk(key, group.datum, std::move(partial_chunk)));
    }

    notify_on_pressure();
    return Status::OK();
}

Status BroadcastExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    for (auto* source : _source->get_sources()) {
        source->add_chunk(chunk);
    }
    return Status::OK();
}

Status PassthroughExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t sources_num = _source->get_sources().size();
    if (sources_num == 1) {
        _source->get_sources()[0]->add_chunk(chunk);
    } else {
        _source->get_sources()[(_next_accept_source++) % sources_num]->add_chunk(chunk);
    }

    return Status::OK();
}

Status DirectThroughExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t sources_num = _source->get_sources().size();
    _source->get_sources()[(sink_driver_sequence) % sources_num]->add_chunk(chunk);

    return Status::OK();
}

Status ConnectorSinkPassthroughExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t sources_num = _source->get_sources().size();
    if (sources_num == 1) {
        _source->get_sources()[0]->add_chunk(chunk);
    } else if (_scale_once) {
        const size_t min_scale_bytes =
                static_cast<size_t>(std::max<int64_t>(0, config::writer_scaling_min_size_mb)) * 1024ULL * 1024ULL;
        // Count and check in one step, or the sink drivers that reach the threshold together would all pick writer 0.
        const size_t processed = _data_processed.fetch_add(chunk->bytes_usage(), std::memory_order_relaxed);
        _source->get_sources()[processed < min_scale_bytes ? 0 : sink_driver_sequence % sources_num]->add_chunk(chunk);
    } else {
        // Scale up writers when current buffer memory utilization exceeds 50% of the active writers' buffer budget
        // and data processed exceeds current writer count * writer_scaling_min_size_mb. Checking utilization against
        // active writers (rather than all max_input_dop drivers) allows a saturated single writer to scale promptly
        // without requiring gigabytes of queued chunks first, while still avoiding over-scaling when active writers
        // keep up.
        size_t current_writers = _writer_count.load(std::memory_order_relaxed);
        const size_t min_scale_bytes =
                static_cast<size_t>(std::max<int64_t>(0, config::writer_scaling_min_size_mb)) * 1024ULL * 1024ULL;
        if (current_writers < sources_num && _memory_manager->is_half_full_for_drivers(current_writers) &&
            _data_processed.load(std::memory_order_relaxed) > current_writers * min_scale_bytes) {
            if (_writer_count.compare_exchange_strong(current_writers, current_writers + 1)) {
                ++current_writers;
            }
        }
        // Clamp locally so the index computation remains safe against concurrent increments.
        size_t writer_count = std::min(current_writers, sources_num);
        _source->get_sources()[(_next_accept_source++) % writer_count]->add_chunk(chunk);
        if (writer_count < sources_num) {
            _data_processed += chunk->bytes_usage();
        }
    }

    return Status::OK();
}

bool LocalExchanger::need_input() const {
    return !_memory_manager->is_full() && !is_all_sources_finished();
}

void RandomPassthroughExchanger::incr_sinker() {
    LocalExchanger::incr_sinker();
    _random_partitioners.emplace_back(std::make_unique<RandomPartitioner>(_source));
}

Status RandomPassthroughExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t num_rows = chunk->num_rows();
    if (num_rows == 0) {
        return Status::OK();
    }

    size_t num_partitions = _source->get_sources().size();

    auto& partitioner = _random_partitioners[sink_driver_sequence];
    std::shared_ptr<std::vector<uint32_t>> partition_row_indexes = std::make_shared<std::vector<uint32_t>>(num_rows);
    RETURN_IF_ERROR(partitioner->partition_chunk(chunk, num_partitions, *partition_row_indexes));
    RETURN_IF_ERROR(partitioner->send_chunk(chunk, partition_row_indexes));
    return Status::OK();
}

void AdaptivePassthroughExchanger::incr_sinker() {
    LocalExchanger::incr_sinker();
    _random_partitioners.emplace_back(std::make_unique<RandomPartitioner>(_source));
}

Status AdaptivePassthroughExchanger::accept(const ChunkPtr& chunk, const int32_t sink_driver_sequence) {
    size_t num_rows = chunk->num_rows();
    if (num_rows == 0) {
        return Status::OK();
    }

    size_t num_partitions = _source->get_sources().size();

    // NOTE: When total chunk num is greater than num_partitions, passthrough chunk directyly, otherwise
    // random shuffle each rows for the input chunk to seperate it evenly.
    if (_is_pass_through_by_chunk) {
        if (num_partitions == 1) {
            _source->get_sources()[0]->add_chunk(chunk);
        } else {
            _source->get_sources()[(_next_accept_source++) % num_partitions]->add_chunk(chunk);
        }
    } else {
        // The first `num_partitions / 2` will pass through by rows to split more meanly, and if there are more
        // chunks, then pass through by chunks directly.
        if (_source_total_chunk_num++ > num_partitions / 2) {
            _is_pass_through_by_chunk = true;
        }

        auto& partitioner = _random_partitioners[sink_driver_sequence];
        std::shared_ptr<std::vector<uint32_t>> partition_row_indexes =
                std::make_shared<std::vector<uint32_t>>(num_rows);
        RETURN_IF_ERROR(partitioner->partition_chunk(chunk, num_partitions, *partition_row_indexes));
        RETURN_IF_ERROR(partitioner->send_chunk(chunk, partition_row_indexes));
    }
    return Status::OK();
}

} // namespace starrocks::pipeline
