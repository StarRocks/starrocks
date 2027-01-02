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

#include "connector/common/partitioned_connector_chunk_sink.h"

#include "column/chunk.h"
#include "common/status.h"
#include "connector/common/hive_partition_utils.h"
#include "connector/common/partition_chunk_writer_memory_manager.h"
#include "formats/file_writer.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

PartitionedConnectorChunkSink::PartitionedConnectorChunkSink(
        std::vector<std::string> partition_columns,
        std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
        std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory, RuntimeState* state,
        bool support_null_partition)
        : _partition_column_names(std::move(partition_columns)),
          _partition_column_evaluators(std::move(partition_column_evaluators)),
          _partition_chunk_writer_factory(std::move(partition_chunk_writer_factory)),
          _state(state),
          _support_null_partition(support_null_partition) {}

Status PartitionedConnectorChunkSink::init(formats::AsyncFlushStreamPoller* poller, RuntimeProfile* profile,
                                           SinkMemoryManager* sink_mem_mgr) {
    _io_poller = poller;
    _profile = profile;
    DCHECK(sink_mem_mgr != nullptr);
    auto op_mem_mgr = std::make_unique<PartitionChunkWriterMemoryManager>();
    init_profile();
    RETURN_IF_ERROR(ColumnEvaluator::init(_partition_column_evaluators));
    for (auto& checker : _decimal_range_checkers) {
        RETURN_IF_ERROR(checker.init());
    }
    RETURN_IF_ERROR(_partition_chunk_writer_factory->init());
    RETURN_IF_ERROR(op_mem_mgr->init(&_writers, _io_poller));
    _partition_writer_mem_mgr = op_mem_mgr.get();
    _op_mem_mgr = sink_mem_mgr->register_child_manager(std::move(op_mem_mgr));
    return Status::OK();
}

void PartitionedConnectorChunkSink::init_profile() {
    if (_profile == nullptr) {
        _profile = _state->obj_pool()->add(new RuntimeProfile("ConnectorSink"));
    }

    std::string partition_names = fmt::format("{}", fmt::join(_partition_column_names, ","));
    _profile->add_info_string("PartitionColumns", partition_names);

    _sink_profile = _state->obj_pool()->add(new connector::ConnectorSinkProfile());
    _sink_profile->runtime_profile = _profile;
    _sink_profile->partition_writer_counter = ADD_COUNTER(_profile, "PartitionWriters", TUnit::UNIT);
    _sink_profile->write_file_counter = ADD_COUNTER(_profile, "WriteFiles", TUnit::UNIT);
    _sink_profile->write_file_record_counter = ADD_COUNTER(_profile, "WriteFileRecords", TUnit::UNIT);
    _sink_profile->write_file_bytes = ADD_COUNTER(_profile, "WriteFileBytes", TUnit::BYTES);

    // Timer metrics
    _sink_profile->write_file_timer = ADD_TIMER(_profile, "WriteFileTime");
    _sink_profile->commit_file_timer = ADD_TIMER(_profile, "CommitFileTime");
    _sink_profile->sort_timer = ADD_TIMER(_profile, "SortTime");
    _sink_profile->spill_chunk_timer = ADD_TIMER(_profile, "SpillChunkTime");
    _sink_profile->merge_blocks_timer = ADD_TIMER(_profile, "MergeBlocksTime");

    // Memory usage peak metrics
    _sink_profile->spilling_bytes_usage_peak = ADD_PEAK_COUNTER(_profile, "SpillingBytesUsagePeak", TUnit::BYTES);
}

Status PartitionedConnectorChunkSink::write_partition_chunk(const std::string& partition,
                                                            const std::vector<int8_t>& partition_field_null_list,
                                                            const ChunkPtr& chunk) {
    // partition_field_null_list is used to distinguish with the secenario like NULL and string "null"
    // They are under the same dir path, but should not in the same data file.
    // We should record them in different files so that each data file could has its own meta info.
    // otherwise, the scanFileTask may filter data incorrectly.
    PartitionKey partition_key = std::make_pair(partition, partition_field_null_list);
    auto it = _partition_chunk_writers.find(partition_key);
    if (it != _partition_chunk_writers.end()) {
        return it->second->write(chunk);
    } else {
        auto writer = _partition_chunk_writer_factory->create(partition, partition_field_null_list);
        auto commit_callback = [this](const CommitResult& r) { this->callback_on_commit(r); };
        auto error_handler = [this](const Status& s) { this->set_status(s); };
        writer->set_commit_callback(commit_callback);
        writer->set_error_handler(error_handler);
        writer->set_io_poller(_io_poller);
        writer->set_sink_profile(_sink_profile);
        auto st = writer->init();
        if (!st.ok()) {
            set_status(st);
            return st;
        }
        // save the writer to the map, so errors from subsequent write() can be correctly handled.
        _partition_chunk_writers[partition_key] = writer;
        _writers.push_back(writer);
        COUNTER_UPDATE(_sink_profile->partition_writer_counter, 1);
        RETURN_IF_ERROR(writer->write(chunk));
    }
    return Status::OK();
}

Status PartitionedConnectorChunkSink::check_decimal_ranges(const ChunkPtr& chunk) const {
    for (const auto& checker : _decimal_range_checkers) {
        RETURN_IF_ERROR(checker.check(chunk.get()));
    }
    return Status::OK();
}

Status PartitionedConnectorChunkSink::add(const ChunkPtr& chunk) {
    RETURN_IF_ERROR(check_decimal_ranges(chunk));
    std::string partition = DEFAULT_PARTITION;
    bool partitioned = !_partition_column_names.empty();
    if (partitioned) {
        ASSIGN_OR_RETURN(partition,
                         HivePartitionUtils::make_partition_name(_partition_column_names, _partition_column_evaluators,
                                                                 chunk.get(), _support_null_partition));
    }

    RETURN_IF_ERROR(
            write_partition_chunk(partition, std::vector<int8_t>(_partition_column_evaluators.size(), 0), chunk));
    return Status::OK();
}

Status PartitionedConnectorChunkSink::finish() {
    // Flushing data to disk to make more memory space for subsequent merge operations.
    for (auto& [partition_key, writer] : _partition_chunk_writers) {
        RETURN_IF_ERROR(writer->flush());
    }
    for (auto& [partition_key, writer] : _partition_chunk_writers) {
        RETURN_IF_ERROR(writer->wait_flush());
    }
    for (auto& [partition_key, writer] : _partition_chunk_writers) {
        RETURN_IF_ERROR(writer->finish());
    }
    return Status::OK();
}

void PartitionedConnectorChunkSink::push_rollback_action(const std::function<void()>& action) {
    // Not a very frequent operation, so use unique_lock here is ok.
    std::unique_lock<std::shared_mutex> wlck(_mutex);
    _rollback_actions.push_back(action);
}

void PartitionedConnectorChunkSink::rollback() {
    std::shared_lock<std::shared_mutex> rlck(_mutex);
    for (auto& action : _rollback_actions) {
        action();
    }
}

void PartitionedConnectorChunkSink::set_status(const Status& status) {
    std::unique_lock<std::shared_mutex> wlck(_mutex);
    _status.update(status);
}

Status PartitionedConnectorChunkSink::status() {
    std::shared_lock<std::shared_mutex> rlck(_mutex);
    return _status;
}

bool PartitionedConnectorChunkSink::is_finished() {
    for (auto& [partition_key, writer] : _partition_chunk_writers) {
        if (!writer->is_finished()) {
            return false;
        }
    }
    return true;
}

void PartitionedConnectorChunkSink::register_memory_candidates(SinkOperatorMemoryManager* op_mem_mgr) {
    auto* partition_mem_mgr = dynamic_cast<PartitionChunkWriterMemoryManager*>(op_mem_mgr);
    DCHECK(partition_mem_mgr != nullptr);
    if (partition_mem_mgr != nullptr) {
        partition_mem_mgr->add_candidates(&_writers);
    }
}

} // namespace starrocks::connector
