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

#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "base/status.h"
#include "common/statusor.h"
#include "common/thread/priority_thread_pool.hpp"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "formats/column_evaluator.h"
#include "formats/file_commit_result.h"
#include "gen_cpp/Types_types.h"
#include "types/type_descriptor.h"

namespace starrocks::connector {

// Helpers that turn values into the text forms of the Delta Lake log.
class DeltaLakeSinkUtils {
public:
    // Delta Lake keeps string bounds to this many characters, as Delta Spark does.
    static constexpr size_t MAX_STRING_STATS_LENGTH = 32;
    static constexpr const char* NULL_PARTITION_DIR = "__HIVE_DEFAULT_PARTITION__";

    // Escapes a partition directory component the way Hive and Delta Spark do.
    static std::string escape_path_name(const std::string& name);

    // The directory name component of a partition value; nullopt is the null partition directory.
    // A value that escapes to the null directory name gets a different spelling, so the two never share a
    // directory.
    static std::string partition_dir_value(const std::optional<std::string>& value);

    // The Delta partition value serialization of row `idx`, or nullopt when the value is null.
    // An empty string is null too: the Delta protocol reads an empty partition value as null.
    static StatusOr<std::optional<std::string>> partition_value(const TypeDescriptor& type, const ColumnPtr& column,
                                                                int idx);

    // Converts a bound in the Parquet PLAIN encoding, as written for `type` by the StarRocks Parquet
    // writer, to Delta statistics text. Returns nullopt when the type has no supported bound or the
    // bound cannot be stated exactly, so a reported bound is never tighter than the data.
    static std::optional<std::string> stats_bound(const TypeDescriptor& type, const std::string& plain_value,
                                                  bool is_max);
};

class DeltaLakeChunkSink : public PartitionedConnectorChunkSink {
public:
    DeltaLakeChunkSink(std::vector<std::string> partition_columns,
                       std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                       std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory, RuntimeState* state,
                       std::string root_path, std::map<std::string, TypeDescriptor> stats_column_types);

    ~DeltaLakeChunkSink() override = default;

    Status add(const ChunkPtr& chunk) override;

    void callback_on_commit(const CommitResult& result) override;

    // Returns the partition directory (with a trailing slash) of row `row` of the evaluated partition
    // columns, and records its partition values for the files written under it. Exposed for tests.
    StatusOr<std::string> resolve_partition(const Columns& columns, size_t row);

    // Builds the commit info of one written file. Exposed for tests.
    StatusOr<TDeltaLakeDataFile> make_data_file(const formats::FileCommitResult& file_result);

    // Whether every row has the partition values of the first row. Exposed for tests.
    static bool same_partition_as_first_row(const Columns& columns, size_t num_rows);

private:
    // The partition directory of a row. Also fills `values` with its partition values when `values` is not null.
    StatusOr<std::string> partition_dir_of(const Columns& columns, size_t row,
                                           std::vector<TDeltaLakePartitionValue>* values) const;

    const std::string _root_path;
    // Columns whose statistics are reported, with the types they were written with.
    const std::map<std::string, TypeDescriptor> _stats_column_types;

    std::mutex _partition_values_mutex;
    // Partition directory (with trailing slash) -> the partition values of the files written under it.
    std::map<std::string, std::vector<TDeltaLakePartitionValue>> _partition_values;
};

struct DeltaLakeChunkSinkContext : public ConnectorSinkContext {
    ~DeltaLakeChunkSinkContext() override = default;

    std::string path;
    std::vector<std::string> data_column_names;
    std::vector<std::unique_ptr<ColumnEvaluator>> data_column_evaluators;
    std::vector<std::string> partition_column_names;
    std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators;
    // Data columns to report statistics for, with the types they are written with.
    std::map<std::string, TypeDescriptor> stats_column_types;
    int64_t max_file_size = 128L * 1024 * 1024;
    TCompressionType::type compression_type = TCompressionType::UNKNOWN_COMPRESSION;
    std::map<std::string, std::string> options;
    PriorityThreadPool* executor = nullptr;
    TCloudConfiguration cloud_conf;
    RuntimeState* runtime_state = nullptr;
};

class DeltaLakeChunkSinkProvider : public ConnectorSinkProvider {
public:
    explicit DeltaLakeChunkSinkProvider(std::shared_ptr<DeltaLakeChunkSinkContext> ctx);
    ~DeltaLakeChunkSinkProvider() override = default;

    StatusOr<std::unique_ptr<ConnectorSink>> create_sink(int32_t driver_id) override;

private:
    std::shared_ptr<DeltaLakeChunkSinkContext> _ctx;
};

} // namespace starrocks::connector
