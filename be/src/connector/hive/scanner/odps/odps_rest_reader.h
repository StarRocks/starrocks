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

#include <arrow/ipc/reader.h>
#include <arrow/memory_pool.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace starrocks {

struct OdpsReadSplit {
    std::string endpoint;
    std::string table_data_resource;
    std::string session_id;
    std::string quota;
    std::optional<int64_t> index;
    int64_t offset = 0;
    int64_t count = 0;
    int batch_rows = 4096;
    // Zero uses the server's raw batch size default.
    int64_t batch_raw_size = 0;
    // Match the Java SDK RestClient defaults.
    long connect_timeout_s = 10;
    // Maximum active wait for a body refill (including connect on the first wait).
    // Time spent consuming the previous batch does not count.
    int read_timeout_s = 120;
};

// Signed and cancellable TableRead for an FE-planned split. Transient failures
// may retry only before observing HTTP 200 or receiving stream bytes. A lost
// response can still mean another server-side request. Never replay delivered rows. A null batch means both HTTP and IPC ended cleanly.
class OdpsRestReader {
public:
    // Per split, shared across attempts so a failed open is also observable.
    struct Stats {
        std::string request_id; // Last attempt only. Do not attach high-cardinality IDs to profiles.
        int64_t http_requests = 0;
        int64_t body_bytes = 0;
        int64_t peak_receive_bytes = 0;
        int64_t io_ns = 0; // Includes retry backoff, excludes Arrow decoding.
        // Disjoint pump phases. Their sum plus retry backoff equals io_ns.
        int64_t response_ns = 0;
        int64_t body_ns = 0;
        int64_t finish_ns = 0;
        int64_t retry_backoff_ns = 0;
        // Diagnostics within those phases. First byte includes DNS and connection setup.
        int64_t first_byte_ns = 0;
        // From the first attempt through the first nonempty data batch, including backoff.
        int64_t first_batch_ns = 0;
        // next() IPC processing and validation excluding HTTP pump time.
        int64_t decode_ns = 0;
        int64_t arrow_batches = 0;
        int64_t dictionary_batches = 0; // Data batches with dictionary columns, not IPC dictionary messages.
        bool extended_ipc = false;
        int64_t metrics_frames = 0;
        // Optional durations are independent. A reported zero is a valid sample.
        int64_t server_processing_samples = 0;
        int64_t rate_limit_samples = 0;
        int64_t server_processing_ns = 0;
        int64_t rate_limit_ns = 0;
    };

    using BatchPtr = std::shared_ptr<arrow::RecordBatch>;

    // The caller owns pool and must keep it alive through the last returned batch.
    static arrow::Result<std::unique_ptr<OdpsRestReader>> open(const OdpsReadSplit& split, std::string_view access_id,
                                                               std::string_view access_key,
                                                               std::function<bool()> cancelled,
                                                               std::shared_ptr<Stats> stats,
                                                               arrow::MemoryPool* pool = arrow::default_memory_pool());
    arrow::Result<BatchPtr> next();

private:
    class HttpInput;
    using IpcReaderPtr = std::shared_ptr<arrow::ipc::RecordBatchStreamReader>;

    OdpsRestReader(std::shared_ptr<HttpInput> input, IpcReaderPtr reader, std::optional<int64_t> remaining_rows);

    static arrow::Result<IpcReaderPtr> open_ipc_stream(const std::shared_ptr<HttpInput>& input);
    static arrow::Result<IpcReaderPtr> open_first_stream(const std::shared_ptr<HttpInput>& input);
    arrow::Result<BatchPtr> read_next_batch();
    arrow::Status check_row_count(const arrow::RecordBatch* data);

    std::shared_ptr<HttpInput> _input;
    IpcReaderPtr _reader;
    std::optional<int64_t> _remaining_rows;
    bool _finished = false;
    bool _metrics_stream = false;
    arrow::Status _failure;
};

} // namespace starrocks
