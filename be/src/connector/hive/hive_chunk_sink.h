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

#include <fmt/format.h>

#include <boost/thread/future.hpp>
#include <future>

#include "base/status.h"
#include "common/thread/priority_thread_pool.hpp"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"

namespace starrocks::connector {

class HiveChunkSink : public PartitionedConnectorChunkSink {
public:
    HiveChunkSink(std::vector<std::string> partition_columns,
                  std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                  std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory, RuntimeState* state);

    ~HiveChunkSink() override = default;

    void callback_on_commit(const CommitResult& result) override;
};

struct HiveChunkSinkContext : public ConnectorSinkContext {
    ~HiveChunkSinkContext() override = default;

    std::string path;
    std::vector<std::string> data_column_names;
    std::vector<std::unique_ptr<ColumnEvaluator>> data_column_evaluators;
    // The declared types to check DECIMAL values against, by column name. Empty means no check.
    std::map<std::string, TTypeDesc> decimal_column_types;
    std::vector<std::string> partition_column_names;
    std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators;
    int64_t max_file_size = 128L * 1024 * 1024;
    std::string format;
    TCompressionType::type compression_type = TCompressionType::UNKNOWN_COMPRESSION;
    std::map<std::string, std::string> options;
    PriorityThreadPool* executor = nullptr;
    TCloudConfiguration cloud_conf;
    RuntimeState* runtime_state = nullptr;
};

class HiveChunkSinkProvider : public ConnectorSinkProvider {
public:
    explicit HiveChunkSinkProvider(std::shared_ptr<HiveChunkSinkContext> ctx);
    ~HiveChunkSinkProvider() override = default;

    StatusOr<std::unique_ptr<ConnectorSink>> create_sink(int32_t driver_id) override;

private:
    std::shared_ptr<HiveChunkSinkContext> _ctx;
};

} // namespace starrocks::connector
