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

#include "common/status.h"
#include "common/thread/priority_thread_pool.hpp"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"

namespace starrocks::connector {

class FileChunkSink : public PartitionedConnectorChunkSink {
public:
    FileChunkSink(std::vector<std::string> partition_columns,
                  std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                  std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory, RuntimeState* state);

    ~FileChunkSink() override = default;

    void callback_on_commit(const CommitResult& result) override;
};

struct FileChunkSinkContext : public ConnectorSinkContext {
    ~FileChunkSinkContext() override = default;

    std::string path;
    // when non-empty, starts the file names instead of the query id, see LocationProvider::with_user_prefix
    std::string file_name_prefix;
    // whether a single sink driver writes all the files of the query
    bool write_single_file = false;
    // whether the files may replace files that already have their names, set only with file_name_prefix
    bool allow_overwrite = false;
    std::vector<std::string> column_names;
    std::vector<std::unique_ptr<ColumnEvaluator>> column_evaluators;
    std::vector<int32_t> partition_column_indices;
    int64_t max_file_size = 128L * 1024 * 1024;
    std::string format;
    TCompressionType::type compression_type = TCompressionType::UNKNOWN_COMPRESSION;
    std::map<std::string, std::string> options;
    PriorityThreadPool* executor = nullptr;
    TCloudConfiguration cloud_conf;
    RuntimeState* runtime_state = nullptr;
};

class FileChunkSinkProvider : public ConnectorSinkProvider {
public:
    explicit FileChunkSinkProvider(std::shared_ptr<FileChunkSinkContext> ctx);
    ~FileChunkSinkProvider() override = default;

    StatusOr<std::unique_ptr<ConnectorSink>> create_sink(int32_t driver_id) override;

private:
    std::shared_ptr<FileChunkSinkContext> _ctx;
};

} // namespace starrocks::connector
